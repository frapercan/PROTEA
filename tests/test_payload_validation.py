"""Boundary payload validation tests (T1.8 of master plan v3).

Every operation registered in :class:`OperationRegistry` is expected to
call ``XxxPayload.model_validate(payload)`` as the first statement of
its ``execute`` method, so malformed dispatch payloads fail loudly at
the operation entry point rather than corrupting downstream state.

This module covers the runtime side of that guarantee with one
negative case per registered payload class. The static guarantee that
every payload class derives from ``protea_contracts.ProteaPayload`` is
covered by ``tests/test_contracts_invariants.py`` (T1.7, PR #371).

Approach: each test is unit shaped. We construct a deliberately bad
``dict`` payload, call ``Payload.model_validate(bad)`` directly, and
assert that ``pydantic.ValidationError`` is raised with the expected
field flagged. This is fast (no DB, no HTTP), and it mirrors what
runs inside ``execute`` at line 1 of the operation body, so it pins
the boundary contract without depending on the dispatch layer (where
``ValidationError`` is wrapped into a FAILED job and the underlying
error type is lost).

The ``ping`` operation is exempt: it has no payload schema by design.

Negative-case matrix
--------------------

For each operation we exercise one of three failure modes (whichever
is most representative for the payload):

* missing-required: drop a required field, assert the field appears
  in the error locations.
* wrong-type: send a string where an int is expected (strict mode is
  inherited from ``ProteaPayload``), assert the field appears.
* invariant-violation: send a payload that satisfies field types but
  breaks a ``model_validator``, assert the error message matches.
"""

from __future__ import annotations

from typing import Any

import pytest
from protea_contracts import (
    PredictGOTermsBatchPayload,
    PredictGOTermsPayload,
    StorePredictionsPayload,
)
from pydantic import BaseModel, ValidationError

from protea.core.operation_catalog import build_operation_registry
from protea.core.operations._calibration_payload import (
    ApplyCoverageGuaranteePayload,
    ApplyPayload,
    FitCalibratedMaximumPayload,
    FitRegimeCalibrationPayload,
    FitStratumMixturePayload,
    FitStratumRouterPayload,
    PickOnFittingWindowsPayload,
)
from protea.core.operations.analyze_annotation_evolution import (
    AnalyzeAnnotationEvolutionPayload,
)
from protea.core.operations.apply_learned_encoder import ApplyLearnedEncoderPayload
from protea.core.operations.apply_reranker_over_sources import ApplyRerankerOverSourcesPayload
from protea.core.operations.apply_supervised_head import ApplySupervisedHeadPayload
from protea.core.operations.apply_world_model import ApplyWorldModelPayload
from protea.core.operations.archive_ontology_snapshot import (
    ArchiveOntologySnapshotPayload,
)
from protea.core.operations.attribute_knowledge_transitions import (
    AttributeKnowledgeTransitionsPayload,
)
from protea.core.operations.audit_evaluation_frames import (
    AuditEvaluationFramesPayload,
)
from protea.core.operations.audit_per_protein_artifacts import (
    AuditPerProteinArtifactsPayload,
)
from protea.core.operations.build_go_cooccurrence import BuildGoCooccurrencePayload
from protea.core.operations.build_method_bundle import BuildMethodBundlePayload
from protea.core.operations.check_presence_against_window_truth import (
    CheckPresenceAgainstWindowTruthPayload,
)
from protea.core.operations.compare_paired_panels import ComparePairedPanelsPayload
from protea.core.operations.compute_embedding_space_statistics import (
    ComputeEmbeddingSpaceStatisticsPayload,
)
from protea.core.operations.compute_embeddings import (
    ComputeEmbeddingsBatchPayload,
    ComputeEmbeddingsPayload,
    StoreEmbeddingsPayload,
)
from protea.core.operations.compute_information_accretion import (
    ComputeInformationAccretionPayload,
)
from protea.core.operations.compute_residue_word_statistics import (
    ComputeResidueWordStatisticsPayload,
)
from protea.core.operations.count_backend_parameters import (
    CountBackendParametersPayload,
)
from protea.core.operations.declare_corpus_population import (
    DeclareCorpusPopulationPayload,
)
from protea.core.operations.declare_exam_population import (
    DeclareExamPopulationPayload,
)
from protea.core.operations.declare_member_taxa import DeclareMemberTaxaPayload
from protea.core.operations.declare_operating_threshold import (
    DeclareOperatingThresholdPayload,
)
from protea.core.operations.declare_photo_member_set import (
    DeclarePhotoMemberSetPayload,
)
from protea.core.operations.declare_query_set_provenance import (
    DeclareQuerySetProvenancePayload,
)
from protea.core.operations.declare_window_sample import DeclareWindowSamplePayload
from protea.core.operations.encode_residue_sparse import (
    EncodeResidueSparseBatchPayload,
    EncodeResidueSparsePayload,
)
from protea.core.operations.encode_residue_vocabulary import (
    EncodeResidueVocabularyBatchPayload,
    EncodeResidueVocabularyPayload,
)
from protea.core.operations.evaluate_prediction_set import EvaluatePredictionSetPayload
from protea.core.operations.export_bundle_inputs import ExportBundleInputsPayload
from protea.core.operations.export_evaluation_targets import (
    ExportEvaluationTargetsPayload,
)
from protea.core.operations.export_evidence_tokens import ExportEvidenceTokensPayload
from protea.core.operations.export_gate_bundle import ExportGateBundlePayload
from protea.core.operations.export_head_training_set import ExportHeadTrainingSetPayload
from protea.core.operations.export_minijobs._export_features_batch import (
    ExportFeaturesBatchPayload,
)
from protea.core.operations.export_minijobs._export_knn_batch import (
    ExportKnnBatchPayload,
)
from protea.core.operations.export_minijobs._export_write import (
    ExportWritePayload,
)
from protea.core.operations.export_minijobs.export_coordinator import (
    ExportCoordinatorPayload,
)
from protea.core.operations.export_reranker_dataset_from_sources import (
    ExportRerankerDatasetPayload,
)
from protea.core.operations.export_research_dataset import (
    ExportResearchDatasetPayload,
)
from protea.core.operations.export_segment_encoder_inputs import (
    ExportSegmentEncoderInputsPayload,
)
from protea.core.operations.export_transitions_dataset import (
    ExportTransitionsDatasetPayload,
)
from protea.core.operations.export_world_model_training_set import (
    ExportWorldModelTrainingSetPayload,
)
from protea.core.operations.extract_goa_universe import ExtractGoaUniversePayload
from protea.core.operations.fetch_uniprot_metadata import (
    FetchUniProtMetadataPayload,
)
from protea.core.operations.fit_own_annotation_ranker import FitOwnAnnotationRankerPayload
from protea.core.operations.fit_reranker_over_sources import FitRerankerOverSourcesPayload
from protea.core.operations.generate_evaluation_set import (
    GenerateEvaluationSetPayload,
)
from protea.core.operations.ingest_method_predictions import (
    IngestMethodPredictionsPayload,
)
from protea.core.operations.insert_proteins import InsertProteinsPayload
from protea.core.operations.link_protein_sequences import LinkProteinSequencesPayload
from protea.core.operations.load_cut_photo import LoadCutPhotoPayload
from protea.core.operations.load_embedding_bank import LoadEmbeddingBankPayload
from protea.core.operations.load_goa_annotations import (
    LoadGOAAnnotationsPayload,
)
from protea.core.operations.load_head_weights import LoadHeadWeightsPayload
from protea.core.operations.load_homology_self_scores import LoadHomologySelfScoresPayload
from protea.core.operations.load_homology_table import LoadHomologyTablePayload
from protea.core.operations.load_interpro_go_mapping import (
    LoadInterProGoMappingPayload,
)
from protea.core.operations.load_knowledge_presence import LoadKnowledgePresencePayload
from protea.core.operations.load_observation_store import LoadObservationStorePayload
from protea.core.operations.load_ontology_history import LoadOntologyHistoryPayload
from protea.core.operations.load_protein_facts import LoadProteinFactsPayload
from protea.core.operations.load_lexicon_bank import LoadLexiconBankPayload
from protea.core.operations.load_ontology_aliases import (
    LoadOntologyAliasesPayload,
)
from protea.core.operations.load_ontology_snapshot import (
    LoadOntologySnapshotPayload,
)
from protea.core.operations.load_quickgo_annotations import (
    LoadQuickGOAnnotationsPayload,
)
from protea.core.operations.load_segment_families import LoadSegmentFamiliesPayload
from protea.core.operations.load_swissprot_release import (
    LoadSwissProtReleasePayload,
)
from protea.core.operations.load_term_codes import LoadTermCodesPayload
from protea.core.operations.load_world_model_weights import LoadWorldModelWeightsPayload
from protea.core.operations.measure_embedding_magnitude import (
    MeasureEmbeddingMagnitudePayload,
)
from protea.core.operations.measure_knowledge_transitions import (
    MeasureKnowledgeTransitionsPayload,
)
from protea.core.operations.place_window_targets import PlaceWindowTargetsPayload
from protea.core.operations.predict_go_terms_from_interpro import (
    PredictGOTermsFromInterProPayload,
)
from protea.core.operations.read_operating_point import ReadOperatingPointPayload
from protea.core.operations.refresh_goa_release_dates import (
    RefreshGoaReleaseDatesPayload,
)
from protea.core.operations.register_ingested_method import (
    RegisterIngestedMethodPayload,
)
from protea.core.operations.resolve_protein_metadata import (
    ResolveProteinMetadataPayload,
)
from protea.core.operations.resolve_protein_sequences import (
    ResolveProteinSequencesPayload,
)
from protea.core.operations.retire_evaluation_sets import (
    RetireEvaluationSetsPayload,
)
from protea.core.operations.run_co_annotation import RunCoAnnotationPayload
from protea.core.operations.run_count_map import RunCountMapPayload
from protea.core.operations.run_homology_transfer import RunHomologyTransferPayload
from protea.core.operations.run_interproscan_batch import (
    RunInterProScanBatchPayload,
)
from protea.core.operations.run_method import RunMethodPayload
from protea.core.operations.run_own_annotations import RunOwnAnnotationsPayload
from protea.core.operations.run_term_frequency import RunTermFrequencyPayload
from protea.core.operations.score_prediction_set import ScorePredictionSetPayload
from protea.core.operations.seal_evaluation_frames import SealEvaluationFramesPayload
from protea.core.operations.seal_evaluation_groundtruth import (
    SealEvaluationGroundtruthPayload,
)
from protea.core.operations.store_evidence_channels import StoreEvidenceChannelsPayload
from protea.core.operations.store_residue_codes import StoreResidueCodesPayload
from protea.core.operations.stratify_evaluation import StratifyEvaluationPayload
from protea.core.operations.summarize_prediction_sets import SummarizePredictionSetsPayload
from protea.core.operations.supersede_evaluation_sets import SupersedeEvaluationSetsPayload
from protea.core.operations.upload_residue_shard import UploadResidueShardPayload
from protea.core.operations.verify_window_against_reference import (
    VerifyWindowAgainstReferencePayload,
)

# (op_name, payload_class, bad_payload, expected_error_field)
#
# ``op_name`` matches the name registered in OperationRegistry so the
# CI dashboard can correlate test failures with dispatch failures.
# ``expected_error_field`` is the JSON-path-like locator pydantic puts
# in ``error['loc']`` (a tuple whose entries may be field names or list
# indices). For invariant failures we use the empty tuple, which is
# pydantic's locator for model level validators.
PayloadNegativeCase = tuple[str, type[BaseModel], dict[str, Any], tuple[str | int, ...]]
PAYLOAD_NEGATIVE_CASES: list[PayloadNegativeCase] = [
    # invariant: a weighted estimator name over unweighted components is the
    # defect this operation exists to prevent, so "auto" is not a value. There
    # is no fallback from ia_weighted; an artefact with no weighted components
    # is a refusal, not an unweighted number under a weighted name.
    (
        "compare_paired_panels",
        ComparePairedPanelsPayload,
        {
            "evaluation_result_id": "a",
            "baseline_evaluation_result_id": "b",
            "weighting": "auto",
        },
        ("weighting",),
    ),
    # invariant: which threshold the estimator is read at changes the interval
    # and is not recoverable from it afterwards, so the operating point is a
    # closed vocabulary for the same reason the weighting is. "auto" is absent
    # for a sharper version of that reason: the only thing it could resolve to
    # is the argmax, which is not a fallback but the other semantics, taken
    # silently by an operation that was asked not to take them.
    (
        "compare_paired_panels",
        ComparePairedPanelsPayload,
        {
            "evaluation_result_id": "a",
            "baseline_evaluation_result_id": "b",
            "operating_point": "auto",
        },
        ("operating_point",),
    ),
    # invariant: a fixed operating point needs the tau it is fixed at. Filling
    # it in from the panel's argmax would reinstate the max-over-tau selection
    # that reading at a declared threshold exists to remove, under the name
    # that says it was removed.
    (
        "compare_paired_panels",
        ComparePairedPanelsPayload,
        {
            "evaluation_result_id": "a",
            "baseline_evaluation_result_id": "b",
            "operating_point": "fixed",
        },
        (),
    ),
    # invariant: the nine panels read as one family share one stream and read
    # balanced percentile bounds; a bca interval corrects each panel on its own and
    # has no joint coverage, so the family refuses it (and it is the default).
    (
        "compare_paired_panels",
        ComparePairedPanelsPayload,
        {
            "evaluation_result_id": "a",
            "baseline_evaluation_result_id": "b",
            "interval_family": "simultaneous",
        },
        (),
    ),
    # invariant: the family is the nine panels. A family of the panels a caller chose
    # needs less widening than the nine, so its intervals would not hold together with
    # the panels it left out.
    (
        "compare_paired_panels",
        ComparePairedPanelsPayload,
        {
            "evaluation_result_id": "a",
            "baseline_evaluation_result_id": "b",
            "interval_family": "simultaneous",
            "interval_method": "percentile",
            "panels": ["NK:MFO", "LK:MFO"],
        },
        (),
    ),
    # invariant: a threshold declared on a percentile reading is relative to each
    # arm and window and travels nowhere; the operation declares on raw readings.
    (
        "declare_operating_threshold",
        DeclareOperatingThresholdPayload,
        {
            "name": "ladder-toy-transport-threshold-ours-raw",
            "evaluation_result_ids": ["4b8f0b48-1f0e-4f45-9c43-5d3e21b2a001"],
            "reading": "percentile_rank",
        },
        ("reading",),
    ),
    # invariant: a reading is per evaluator cell, so its axes include the category
    # and the aspect; a stratum axis alone would read no cell.
    (
        "read_operating_point",
        ReadOperatingPointPayload,
        {
            "evaluation_result_id": "4b8f0b48-1f0e-4f45-9c43-5d3e21b2a001",
            "declared_threshold_id": "4b8f0b48-1f0e-4f45-9c43-5d3e21b2a002",
            "axes": ["homology"],
        },
        ("axes",),
    ),
    # invariant: a population floor of zero would report every cell, including
    # the ones holding a single protein, at the same weight as one holding
    # thousands. The floor is the whole point of withholding.
    (
        "stratify_evaluation",
        StratifyEvaluationPayload,
        {"prediction_set_id": "pset", "artifacts_root": "/tmp/x", "min_population": 0},
        ("min_population",),
    ),
    # invariant: a reference pool of zero would publish a bundle with no donors,
    # which a consumer cannot distinguish from an empty store
    (
        "export_gate_bundle",
        ExportGateBundlePayload,
        {"embedding_config_id": "cfg", "annotation_set_id": "ann", "queries": ["P1"], "ref_n": 0},
        ("ref_n",),
    ),
    # invariant: a sample of zero per band would measure nothing and then
    # recommend scale 1.0, which is the dangerous answer arrived at by accident
    (
        "measure_embedding_magnitude",
        MeasureEmbeddingMagnitudePayload,
        {"embedding_config_id": "cfg", "per_band": 0},
        ("per_band",),
    ),
    # missing-required: embedding_config_ids
    (
        "compute_embeddings",
        ComputeEmbeddingsPayload,
        {"accessions": ["P12345"]},
        ("embedding_config_ids",),
    ),
    # wrong-type: sequence_ids must be list[int], not list[str]
    (
        "compute_embeddings_batch",
        ComputeEmbeddingsBatchPayload,
        {
            "embedding_config_id": "cfg",
            "sequence_ids": ["not", "ints"],
            "parent_job_id": "job",
        },
        ("sequence_ids", 0),
    ),
    # missing-required: sequences (in the legacy one-config shape, which folds
    # into a single group and must still report the field it is missing)
    (
        "store_embeddings",
        StoreEmbeddingsPayload,
        {"parent_job_id": "job", "embedding_config_id": "cfg"},
        ("groups", 0, "sequences"),
    ),
    # missing-required: output_name (one of many required fields)
    (
        "export_research_dataset",
        ExportResearchDatasetPayload,
        {
            "embedding_config_id": "cfg",
            "ontology_snapshot_id": "ont",
            "train_versions": [1],
            "test_versions": [2],
        },
        ("output_name",),
    ),
    # missing-required: search_criteria
    (
        "fetch_uniprot_metadata",
        FetchUniProtMetadataPayload,
        {"page_size": 100},
        ("search_criteria",),
    ),
    # missing-required: old_annotation_set_id and new_annotation_set_id
    (
        "generate_evaluation_set",
        GenerateEvaluationSetPayload,
        {},
        ("old_annotation_set_id",),
    ),
    # missing-required: search_criteria
    (
        "insert_proteins",
        InsertProteinsPayload,
        {"page_size": 50},
        ("search_criteria",),
    ),
    # missing-required: source_version
    (
        "load_goa_annotations",
        LoadGOAAnnotationsPayload,
        {
            "ontology_snapshot_id": "ont",
            "gaf_url": "http://example.org/goa.gaf",
        },
        ("source_version",),
    ),
    # missing-required: source_version
    (
        "load_interpro_go_mapping",
        LoadInterProGoMappingPayload,
        {"mapping_url": "http://example.org/ipr2go"},
        ("source_version",),
    ),
    # missing-required: obo_url
    (
        "load_ontology_snapshot",
        LoadOntologySnapshotPayload,
        {"force_relationships": True},
        ("obo_url",),
    ),
    # A window's Swiss-Prot membership is named by the UniProt release it comes
    # from, and "latest" names a moving target: the whole point of the table is
    # that a release is a fixed set of accessions. A release string that is not
    # <YYYY>_<NN> is refused before anything is downloaded.
    (
        "load_swissprot_release",
        LoadSwissProtReleasePayload,
        {
            "release": "latest",
            "published_at": "2025-06-18",
            "expected_sha256": "0" * 64,
        },
        ("release",),
    ),
    # A photo is named by the sha256 of its manifest, which is what the loader
    # verifies before reading anything else, so a digest that is not one is
    # refused before the directory is opened.
    (
        "load_cut_photo",
        LoadCutPhotoPayload,
        {
            "photo_dir": "/srv/photos/211",
            "manifest_sha256": "not-a-digest",
            "ontology_snapshot_id": "7c5cf2d8-6f0a-4a43-9a43-25e7b8c0a2a1",
        },
        ("manifest_sha256",),
    ),
    # A homology table is named the same way, by its manifest's sha256 (ADR-D61).
    (
        "load_homology_table",
        LoadHomologyTablePayload,
        {"table_dir": "/srv/homology/211", "manifest_sha256": "not-a-digest"},
        ("manifest_sha256",),
    ),
    # And a table's self scores by theirs.
    (
        "load_homology_self_scores",
        LoadHomologySelfScoresPayload,
        {"scores_dir": "/srv/self-scores/211", "manifest_sha256": "not-a-digest"},
        ("manifest_sha256",),
    ),
    # A window placement names its window by id, and nothing else.
    (
        "place_window_targets",
        PlaceWindowTargetsPayload,
        {"evaluation_set_id": "not-a-window"},
        ("evaluation_set_id",),
    ),
    # An embedding bank too, and the configuration it is the bank of (ADR-D62).
    (
        "load_embedding_bank",
        LoadEmbeddingBankPayload,
        {
            "bank_dir": "/srv/banks/photos",
            "embedding_config_id": "not-a-uuid",
            "manifest_sha256": "not-a-digest",
        },
        ("embedding_config_id",),
    ),
    # The statistics of a configuration's space at a cut name the configuration and the
    # photo by id, and nothing else.
    (
        "compute_embedding_space_statistics",
        ComputeEmbeddingSpaceStatisticsPayload,
        {
            "embedding_config_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "cut_photo_id": "photo-211",
        },
        ("cut_photo_id",),
    ),
    # The word statistics of a photo's member sequences name the photo by id (ADR-D71).
    (
        "compute_residue_word_statistics",
        ComputeResidueWordStatisticsPayload,
        {"cut_photo_id": "photo-211"},
        ("cut_photo_id",),
    ),
    # A set of photo members is chosen by the four admission flags and nothing else.
    (
        "declare_photo_member_set",
        DeclarePhotoMemberSetPayload,
        {
            "cut_photo_id": "b98ba58b-fbb3-43cd-a7c6-412a657b826f",
            "any_of": ["truth", "reviewed"],
            "output_name": "donors-level-2",
        },
        ("any_of", 1),
    ),
    # A window sample names its rule: a second rule would draw another set.
    (
        "declare_window_sample",
        DeclareWindowSamplePayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "units_per_cell": 300,
            "seed": "ladder-toy-1",
            "rule": "proportional",
            "output_name": "ladder-toy-targets-194-211",
        },
        ("rule",),
    ),
    # A lexicon bank, by its lexicon's registered weights and its manifest (ADR-D63).
    (
        "load_lexicon_bank",
        LoadLexiconBankPayload,
        {
            "bank_dir": "/srv/banks/photos",
            "name": "lexico-93k",
            "model_weights_id": "not-a-uuid",
            "manifest_sha256": "0" * 64,
        },
        ("model_weights_id",),
    ),
    # Segment families, by their directory and their manifest (ADR-D65).
    (
        "load_segment_families",
        LoadSegmentFamiliesPayload,
        {"families_dir": "/srv/families/211", "manifest_sha256": "not-a-digest"},
        ("manifest_sha256",),
    ),
    # A count map read on a window, with the lexicon bank whose cut gives its units (ADR-D65).
    (
        "run_count_map",
        RunCountMapPayload,
        {
            "evaluation_set_id": "not-a-uuid",
            "lexicon_bank_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
        },
        ("evaluation_set_id",),
    ),
    # Its depth is a positive number of terms, or null for the grid floor; never zero.
    (
        "run_count_map",
        RunCountMapPayload,
        {
            "evaluation_set_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "lexicon_bank_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "top": 0,
        },
        ("top",),
    ),
    # Its exclusion is the target's sequence or its accession, nothing else.
    (
        "run_count_map",
        RunCountMapPayload,
        {
            "evaluation_set_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "lexicon_bank_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "exclusion": "twins",
        },
        ("exclusion",),
    ),
    # A window's targets read from their own non-experimental annotations at t0.
    (
        "run_own_annotations",
        RunOwnAnnotationsPayload,
        {"evaluation_set_id": "not-a-uuid"},
        ("evaluation_set_id",),
    ),
    # A protein's own non-experimental rows carry no truth channel: the truth is the window's.
    (
        "run_own_annotations",
        RunOwnAnnotationsPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "evidence_channels": ["truth"],
        },
        ("evidence_channels",),
    ),
    # Term frequency names its population and its variant from closed vocabularies.
    (
        "run_term_frequency",
        RunTermFrequencyPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "population": "reviewed_experimental",
            "variant": "lafa",
        },
        ("variant",),
    ),
    # LAFA's literal counts LAFA's population, the reviewed experimental members.
    (
        "run_term_frequency",
        RunTermFrequencyPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "population": "experimental",
            "variant": "lafa_direct",
        },
        (),
    ),
    # A co-annotation joins its leaves by noisy-OR or by the maximum, and shrinks by a number
    # at or above 0 that its method code spells exactly in at most nine characters.
    (
        "run_co_annotation",
        RunCoAnnotationPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "population": "experimental",
            "join": "mean",
            "shrinkage": 1.0,
        },
        ("join",),
    ),
    (
        "run_co_annotation",
        RunCoAnnotationPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "population": "experimental",
            "join": "max",
            "shrinkage": -1.0,
        },
        ("shrinkage",),
    ),
    (
        "run_co_annotation",
        RunCoAnnotationPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "population": "experimental",
            "join": "max",
            "shrinkage": 0.000012345,
        },
        ("shrinkage",),
    ),
    # A homology rule is one of three, and a vote names its denominator.
    (
        "run_homology_transfer",
        RunHomologyTransferPayload,
        {"evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf", "rule": "best_hit"},
        ("rule",),
    ),
    (
        "run_homology_transfer",
        RunHomologyTransferPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "rule": "bitscore_identity_vote",
            "identity": "global",
        },
        (),
    ),
    # A cap of 300 hits or more is every hit the table's search kept: no cap.
    (
        "run_homology_transfer",
        RunHomologyTransferPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "rule": "bitscore_vote",
            "denominator": "any_aspect",
            "hit_cap": 300,
        },
        ("hit_cap",),
    ),
    # The query leaves by accession or with its twins; it never votes for itself.
    (
        "run_homology_transfer",
        RunHomologyTransferPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "rule": "top_hit_identity",
            "identity": "local",
            "self_exclusion": "none",
        },
        (),
    ),
    # The literature ladder's calibrations: a fit names its strata from the five keys, the
    # cell among them; one set per fitting window.
    (
        "fit_regime_calibration",
        FitRegimeCalibrationPayload,
        {
            "name": "ladder-toy-reading",
            "fitting_windows": ["4228a366-3dc4-4c30-b4a4-287482a59edf"],
            "sources": [
                {
                    "label": "ours",
                    "kind": "nearest_neighbour",
                    "fit_inputs": {
                        "prediction_sets": {
                            "4228a366-3dc4-4c30-b4a4-287482a59edf": (
                                "6ab4cbfd-711d-432f-be6c-2ad1738cd438"
                            )
                        }
                    },
                }
            ],
            "strata": ["source"],
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "information_accretion_set_ids": {
                "4228a366-3dc4-4c30-b4a4-287482a59edf": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
            },
        },
        ("strata",),
    ),
    # One information-accretion set per fitting window, each window once.
    (
        "fit_regime_calibration",
        FitRegimeCalibrationPayload,
        {
            "name": "ladder-toy-reading",
            "fitting_windows": ["4228a366-3dc4-4c30-b4a4-287482a59edf"],
            "sources": [
                {
                    "label": "ours",
                    "kind": "nearest_neighbour",
                    "fit_inputs": {
                        "prediction_sets": {
                            "4228a366-3dc4-4c30-b4a4-287482a59edf": (
                                "6ab4cbfd-711d-432f-be6c-2ad1738cd438"
                            )
                        }
                    },
                }
            ],
            "strata": ["cell"],
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "information_accretion_set_ids": {
                "7bc4cbfd-711d-432f-be6c-2ad1738cd438": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
            },
        },
        (),
    ),
    (
        "apply_regime_calibration",
        ApplyPayload,
        {
            "calibration_weights_id": "not-a-uuid",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "inputs": {"ours": "6ab4cbfd-711d-432f-be6c-2ad1738cd438"},
        },
        ("calibration_weights_id",),
    ),
    # The maximum reads its sub-sources through their out-of-fold artifacts only.
    (
        "fit_calibrated_maximum",
        FitCalibratedMaximumPayload,
        {
            "name": "ladder-toy-maximum",
            "fitting_windows": ["4228a366-3dc4-4c30-b4a4-287482a59edf"],
            "sub_sources": [
                {
                    "label": "ours",
                    "kind": "nearest_neighbour",
                    "fit_inputs": {"out_of_fold_weights_id": "not-a-uuid"},
                }
            ],
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "information_accretion_set_ids": {
                "4228a366-3dc4-4c30-b4a4-287482a59edf": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
            },
        },
        (),
    ),
    (
        "apply_calibrated_maximum",
        ApplyPayload,
        {
            "calibration_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "inputs": {},
        },
        ("inputs",),
    ),
    # The stratum mixture weighs at least two members, each named once, by one of two
    # weightings; its apply reads each member's calibrated set by id.
    (
        "fit_stratum_mixture",
        FitStratumMixturePayload,
        {
            "name": "ladder-toy-stratum-mixture",
            "fitting_windows": ["4228a366-3dc4-4c30-b4a4-287482a59edf"],
            "members": [
                {
                    "label": "homology",
                    "out_of_fold_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
                    "label_in_weights": "single-source",
                },
                {
                    "label": "term-frequency",
                    "out_of_fold_weights_id": "7bc4cbfd-711d-432f-be6c-2ad1738cd438",
                    "label_in_weights": "prior_truth",
                },
            ],
            "weighting": "best_member",
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "information_accretion_set_ids": {
                "4228a366-3dc4-4c30-b4a4-287482a59edf": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
            },
        },
        ("weighting",),
    ),
    (
        "fit_stratum_mixture",
        FitStratumMixturePayload,
        {
            "name": "ladder-toy-stratum-mixture",
            "fitting_windows": ["4228a366-3dc4-4c30-b4a4-287482a59edf"],
            "members": [
                {
                    "label": "homology",
                    "out_of_fold_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
                    "label_in_weights": "single-source",
                },
                {
                    "label": "homology",
                    "out_of_fold_weights_id": "7bc4cbfd-711d-432f-be6c-2ad1738cd438",
                    "label_in_weights": "single-source",
                },
            ],
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "information_accretion_set_ids": {
                "4228a366-3dc4-4c30-b4a4-287482a59edf": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
            },
        },
        ("members",),
    ),
    (
        "apply_stratum_mixture",
        ApplyPayload,
        {
            "calibration_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "inputs": {"homology": "not-a-uuid"},
        },
        ("inputs",),
    ),
    # The router over those same members takes no weighting and states the shape of its
    # boosters; a tree of one leaf is no tree, and its apply takes exactly the mixture's fields.
    (
        "fit_stratum_router",
        FitStratumRouterPayload,
        {
            "name": "ladder-toy-stratum-router",
            "fitting_windows": ["4228a366-3dc4-4c30-b4a4-287482a59edf"],
            "members": [
                {
                    "label": "homology",
                    "out_of_fold_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
                    "label_in_weights": "single-source",
                },
                {
                    "label": "term-frequency",
                    "out_of_fold_weights_id": "7bc4cbfd-711d-432f-be6c-2ad1738cd438",
                    "label_in_weights": "prior_truth",
                },
            ],
            "shape": {"leaves": 1},
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "information_accretion_set_ids": {
                "4228a366-3dc4-4c30-b4a4-287482a59edf": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
            },
        },
        ("shape", "leaves"),
    ),
    (
        "apply_stratum_router",
        ApplyPayload,
        {
            "calibration_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "inputs": {},
        },
        ("inputs",),
    ),
    # Rung 11b's tokens on the read window name the trees' export their stack is in.
    (
        "export_evidence_tokens",
        ExportEvidenceTokensPayload,
        {
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "mode": "apply",
            "rows": {"homology": "6ab4cbfd-711d-432f-be6c-2ad1738cd438"},
        },
        (),
    ),
    # Rung 11a's export reads a stack of at least one sub-source, as rung 8 declares it.
    (
        "export_reranker_dataset_from_sources",
        ExportRerankerDatasetPayload,
        {
            "name": "ladder-toy-stack",
            "fitting_windows": ["4228a366-3dc4-4c30-b4a4-287482a59edf"],
            "sub_sources": [],
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "information_accretion_set_ids": {
                "4228a366-3dc4-4c30-b4a4-287482a59edf": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
            },
        },
        ("sub_sources",),
    ),
    # Its fit reads an export by the prefix its job wrote, under one of two objectives.
    (
        "fit_reranker_over_sources",
        FitRerankerOverSourcesPayload,
        {
            "name": "ladder-toy-trees",
            "dataset": "reranker-over-sources/211/" + "0" * 64,
            "objective": "regression",
        },
        ("objective",),
    ),
    (
        "fit_reranker_over_sources",
        FitRerankerOverSourcesPayload,
        {"name": "ladder-toy-trees", "dataset": "head-training/211/abc", "objective": "binary"},
        ("dataset",),
    ),
    # Its apply reads the window's information-accretion table, named by its set's id.
    (
        "apply_reranker_over_sources",
        ApplyRerankerOverSourcesPayload,
        {
            "calibration_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "inputs": {"homology_vote_truth": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"},
            "information_accretion_set_id": "not-a-uuid",
        },
        ("information_accretion_set_id",),
    ),
    # Rung 9's fit reads one own annotations set per fitting window, and own channels only.
    (
        "fit_own_annotation_ranker",
        FitOwnAnnotationRankerPayload,
        {
            "name": "ladder-toy-ranker",
            "fitting_windows": ["4228a366-3dc4-4c30-b4a4-287482a59edf"],
            "candidate_sets": {
                "4228a366-3dc4-4c30-b4a4-287482a59edf": "6ab4cbfd-711d-432f-be6c-2ad1738cd438"
            },
            "evidence_channels": ["truth"],
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "information_accretion_set_ids": {
                "4228a366-3dc4-4c30-b4a4-287482a59edf": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
            },
        },
        ("evidence_channels",),
    ),
    # Rung 10: a head's training set is labelled by the one rule of this revision,
    (
        "export_head_training_set",
        ExportHeadTrainingSetPayload,
        {
            "cut_photo_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "members_query_set_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "embedding_config_id": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068",
            "label_rule": "state_at_the_window_end",
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "instance_release": 211,
        },
        ("label_rule",),
    ),
    # Rung 12c: the world model's rebuilt past has one rule, the rows' annotation dates.
    (
        "export_world_model_training_set",
        ExportWorldModelTrainingSetPayload,
        {
            "cut_photo_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "members_query_set_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "evaluation_set_id": "8f3c2a71-0b44-4c55-9a51-7d2f0e9b1c33",
            "embedding_config_id": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068",
            "information_accretion_set_id": "1c9e5b7d-2a3f-4e6b-8c0d-9f8e7a6b5c4d",
            "folds": {"count": 5, "seed": "ladder-folds-1"},
            "instance_release": 211,
            "mask_calibration": {"rule": "release_differences", "span_days": 1096},
        },
        ("mask_calibration", "rule"),
    ),
    # its weights are named by their record's sha256,
    (
        "load_head_weights",
        LoadHeadWeightsPayload,
        {"head_dir": "/srv/heads/211/per_term_logistic", "manifest_sha256": "not-a-digest"},
        ("manifest_sha256",),
    ),
    # and its apply reads the vectors in a space the contracts name.
    (
        "apply_supervised_head",
        ApplySupervisedHeadPayload,
        {
            "model_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "embedding_config_id": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068",
            "embedding_transform": "rotate",
        },
        ("embedding_transform",),
    ),
    # The GO term codes are named by their manifest's sha256.
    (
        "load_term_codes",
        LoadTermCodesPayload,
        {"term_codes_dir": "/srv/term-codes", "manifest_sha256": "a" * 63},
        ("manifest_sha256",),
    ),
    # A knowledge presence store is named by its manifest's sha256, the folder's name;
    (
        "load_knowledge_presence",
        LoadKnowledgePresencePayload,
        {"store_dir": "/srv/knowledge-presence/211/x", "manifest_sha256": "g" * 64},
        ("manifest_sha256",),
    ),
    # and so is each store built beside it (ADR-D75).
    (
        "load_ontology_history",
        LoadOntologyHistoryPayload,
        {"store_dir": "/srv/ontology-history/211/x", "manifest_sha256": "a" * 65},
        ("manifest_sha256",),
    ),
    (
        "load_protein_facts",
        LoadProteinFactsPayload,
        {"store_dir": "/srv/protein-facts/211/x", "manifest_sha256": "not a digest"},
        ("manifest_sha256",),
    ),
    (
        "load_observation_store",
        LoadObservationStorePayload,
        {"store_dir": "/srv/observation/211/x", "manifest_sha256": ""},
        ("manifest_sha256",),
    ),
    # its construction check names each fitting window once,
    (
        "check_presence_against_window_truth",
        CheckPresenceAgainstWindowTruthPayload,
        {
            "knowledge_presence_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "evaluation_set_ids": [
                "6bdafd2d-0000-4000-8000-000000000001",
                "6bdafd2d-0000-4000-8000-000000000001",
            ],
        },
        ("evaluation_set_ids",),
    ),
    # and its transitions are counted up to a cut that is a release number.
    (
        "measure_knowledge_transitions",
        MeasureKnowledgeTransitionsPayload,
        {"knowledge_presence_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf", "cut_release": 0},
        ("cut_release",),
    ),
    # and attributed to the world or the instrument with an ontology history store's folder.
    (
        "attribute_knowledge_transitions",
        AttributeKnowledgeTransitionsPayload,
        {
            "knowledge_presence_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "ontology_history_uri": "/srv/ontology-history/211",
        },
        ("ontology_history_uri",),
    ),
    # The annotation world model's weights are named by their record's lowercase sha256,
    (
        "load_world_model_weights",
        LoadWorldModelWeightsPayload,
        {"world_model_dir": "/srv/world-model/211/" + "a" * 64, "manifest_sha256": "A" * 64},
        ("manifest_sha256",),
    ),
    # and its apply names its weights and its window by their ids.
    (
        "apply_world_model",
        ApplyWorldModelPayload,
        {
            "model_weights_id": "not-a-uuid",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
        },
        ("model_weights_id",),
    ),
    # The guarantee's rule is the one the recipe names.
    (
        "apply_coverage_guarantee",
        ApplyCoverageGuaranteePayload,
        {
            "prediction_set_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "declared_threshold_id": "dce2138a-f5ec-4fc9-b51b-541f0c7c8068",
            "reserve_prediction_set_id": "7bc4cbfd-711d-432f-be6c-2ad1738cd438",
            "rule": "raise_best_term_to_one",
        },
        ("rule",),
    ),
    # A choice lists its reference first in its order.
    (
        "pick_on_fitting_windows",
        PickOnFittingWindowsPayload,
        {
            "choice": "search_space_transform",
            "candidates": [
                {"label": "raw", "weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438"},
                {"label": "whiten", "weights_id": "7bc4cbfd-711d-432f-be6c-2ad1738cd438"},
            ],
            "reference": "raw",
            "order": ["whiten", "raw"],
        },
        (),
    ),
    # A pick names its choice, as its confirmation's label names it.
    (
        "pick_on_fitting_windows",
        PickOnFittingWindowsPayload,
        {
            "choice": "whitening",
            "candidates": [
                {"label": "raw", "weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438"},
                {"label": "whiten", "weights_id": "7bc4cbfd-711d-432f-be6c-2ad1738cd438"},
            ],
            "reference": "raw",
            "order": ["raw", "whiten"],
        },
        ("choice",),
    ),
    # The members' taxa of a loaded photo, named by its manifest's sha256.
    (
        "declare_member_taxa",
        DeclareMemberTaxaPayload,
        {"photo_dir": "/srv/photos/211", "manifest_sha256": "not-a-digest"},
        ("manifest_sha256",),
    ),
    # A batch spans at least one primary key.
    (
        "store_evidence_channels",
        StoreEvidenceChannelsPayload,
        {"ids_per_batch": 0},
        ("ids_per_batch",),
    ),
    # missing-required: source_version
    (
        "load_quickgo_annotations",
        LoadQuickGOAnnotationsPayload,
        {"ontology_snapshot_id": "ont"},
        ("source_version",),
    ),
    # missing-required: ontology_snapshot_id
    (
        "predict_go_terms",
        PredictGOTermsPayload,
        {"embedding_config_id": "cfg", "annotation_set_id": "ann"},
        ("ontology_snapshot_id",),
    ),
    # missing-required: query_accessions
    (
        "predict_go_terms_batch",
        PredictGOTermsBatchPayload,
        {
            "embedding_config_id": "cfg",
            "annotation_set_id": "ann",
            "ontology_snapshot_id": "ont",
            "prediction_set_id": "pred",
            "parent_job_id": "job",
        },
        ("query_accessions",),
    ),
    # wrong-type: predictions must be a list, not a string
    (
        "store_predictions",
        StorePredictionsPayload,
        {
            "parent_job_id": "job",
            "prediction_set_id": "pred",
            "predictions": "not-a-list",
        },
        ("predictions",),
    ),
    # missing-required: source_version
    (
        "predict_go_terms_from_interpro",
        PredictGOTermsFromInterProPayload,
        {
            "embedding_config_id": "cfg",
            "annotation_set_id": "ann",
            "ontology_snapshot_id": "ont",
        },
        ("source_version",),
    ),
    # missing-required: prediction_set_id
    (
        "evaluate_prediction_set",
        EvaluatePredictionSetPayload,
        {"evaluation_set_id": "eval"},
        ("prediction_set_id",),
    ),
    # retired: the evaluator scores what a method stored, so a request that asks
    # it to score with a config is refused with where that is done now
    (
        "evaluate_prediction_set",
        EvaluatePredictionSetPayload,
        {"evaluation_set_id": "eval", "prediction_set_id": "pred", "scoring_config_id": "c"},
        (),
    ),
    # invariant-violation: must provide exactly one of
    # query_set_id / accessions (model_validator after-mode)
    (
        "run_interproscan_batch",
        RunInterProScanBatchPayload,
        {},
        (),
    ),
    # wrong-type: timeout_seconds must be a positive int
    (
        "refresh_goa_release_dates",
        RefreshGoaReleaseDatesPayload,
        {"timeout_seconds": 0},
        ("timeout_seconds",),
    ),
    # missing-required: annotation_set_id
    (
        "build_go_cooccurrence",
        BuildGoCooccurrencePayload,
        {"known_freq_cap": 1000},
        ("annotation_set_id",),
    ),
    # missing-required: output_name
    (
        "export_coordinator",
        ExportCoordinatorPayload,
        {
            "embedding_config_id": "cfg",
            "annotation_set_id": "ann",
            "ontology_snapshot_id": "ont",
            "train_versions": [220, 221],
            "test_versions": [222],
        },
        ("output_name",),
    ),
    # missing-required: pair_id
    (
        "export_knn_batch",
        ExportKnnBatchPayload,
        {
            "coordinator_job_id": "coord",
            "train_snapshot_id": 220,
            "test_snapshot_id": 220,
            "embedding_config_id": "cfg",
            "annotation_set_id": "ann",
            "ontology_snapshot_id": "ont",
        },
        ("pair_id",),
    ),
    # missing-required: coordinator_job_id
    (
        "export_features_batch",
        ExportFeaturesBatchPayload,
        {
            "pair_id": "train-220",
            "temp_knn_uri": None,
            "embedding_config_id": "cfg",
            "annotation_set_id": "ann",
            "ontology_snapshot_id": "ont",
        },
        ("coordinator_job_id",),
    ),
    # missing-required: pair_id (per-pair assembly contract since F-EXPORT-MINIJOB.4)
    (
        "export_write",
        ExportWritePayload,
        {
            "coordinator_job_id": "coord",
            "temp_features_uri": "s3://bucket/temp/x.parquet",
            "embedding_config_id": "cfg",
            "ontology_snapshot_id": "ont",
            "annotation_set_id": "ann",
        },
        ("pair_id",),
    ),
    # missing-required: source_embedding_config_id
    (
        "apply_learned_encoder",
        ApplyLearnedEncoderPayload,
        {"encoder_artifact_path": "/tmp/enc.pt"},
        ("source_embedding_config_id",),
    ),
    # bad-type: source tiene que ser una cadena no vacia. Un source vacio
    # seleccionaria cero releases y la operacion se negaria mas tarde con un
    # mensaje sobre "al menos dos releases", que nombra el sintoma y no la
    # causa.
    (
        "analyze_annotation_evolution",
        AnalyzeAnnotationEvolutionPayload,
        {"source": "   "},
        ("source",),
    ),
    # blank-url: a whitespace gaf_url would reach the GOA plugin, which would
    # build a request against nothing and fail with an HTTP error naming an empty
    # host -- a symptom three layers from the cause. The universe pass is the
    # first thing a release runs, so a bad url here must be refused at the door.
    (
        "extract_goa_universe",
        ExtractGoaUniversePayload,
        {"gaf_url": "   ", "release": 156},
        ("gaf_url",),
    ),
    # missing-release: the release number is written onto every row the pass
    # inserts, as ``protein.first_admitted_release``. Defaulting it would put a
    # wrong number in the corpus, which is worse than refusing the job.
    (
        "extract_goa_universe",
        ExtractGoaUniversePayload,
        {"gaf_url": "http://x/goa_uniprot_all.gaf.156.gz"},
        ("release",),
    ),
    # zero-cap: ``max_accessions`` exists for a smoke run before the real one. A
    # zero would be a pass that resolves nothing and reports success, which reads
    # exactly like a universe that was already complete.
    (
        "resolve_protein_sequences",
        ResolveProteinSequencesPayload,
        {"max_accessions": 0},
        ("max_accessions",),
    ),
    # not-a-boolean: a run that cannot say whether it writes is refused, not guessed.
    (
        "link_protein_sequences",
        LinkProteinSequencesPayload,
        {"dry_run": "perhaps"},
        ("dry_run",),
    ),
    # zero-cap, likewise: a capped smoke run that asks about nothing would report
    # success and read exactly like a platform whose entries were all current.
    (
        "resolve_protein_metadata",
        ResolveProteinMetadataPayload,
        {"max_accessions": 0},
        ("max_accessions",),
    ),
    # bad-vocabulary: evidence_regime must name a known regime. Falling back to
    # a default here would silently widen the IA corpus (ADR-D46).
    (
        "compute_information_accretion",
        ComputeInformationAccretionPayload,
        {
            "ontology_snapshot_id": "snap",
            "annotation_set_id": "ann",
            "evidence_regime": "everything",
        },
        ("evidence_regime",),
    ),
    # missing-required: ontology_snapshot_id
    (
        "archive_ontology_snapshot",
        ArchiveOntologySnapshotPayload,
        {"force": True},
        ("ontology_snapshot_id",),
    ),
    # invariant: the combination cap must be positive. The census takes no
    # required inputs, so this is the only thing it can refuse, and it is a
    # real knob: the combination list is written into a JobEvent as JSONB.
    (
        "audit_evaluation_frames",
        AuditEvaluationFramesPayload,
        {"max_combinations": 0},
        ("max_combinations",),
    ),
    # invariant: the census probes the object store once per (result, setting),
    # so an unbounded run is unbounded I/O against the store and an unbounded
    # detail list written into a JobEvent as JSONB. A cap of zero would probe
    # nothing and report a complete-looking census of an empty corpus, which is
    # the one way a calibration helper can do harm.
    (
        "audit_per_protein_artifacts",
        AuditPerProteinArtifactsPayload,
        {"max_results": 0},
        ("max_results",),
    ),
    # invariant: a report of zero examples is a report of nothing. The seal is
    # asked twice on purpose, and the first answer is the list of what the second
    # would write, so a caller that asks for none has disabled the safeguard
    # rather than tuned it.
    (
        "seal_evaluation_frames",
        SealEvaluationFramesPayload,
        {"max_examples": 0},
        ("max_examples",),
    ),
    # invariant: an empty selection reads as the opposite of itself. Omitting the
    # field means every configuration, and an empty list looks like it means
    # none, but an empty list is falsy, so a selection that narrowed to nothing
    # upstream would silently widen to everything and load every checkpoint in
    # the registry.
    (
        "count_backend_parameters",
        CountBackendParametersPayload,
        {"embedding_config_ids": []},
        ("embedding_config_ids",),
    ),
    # invariant: ``removed`` holds proteins that LOST annotation over the window.
    # The evaluation reports them and never scores them, so accepting them as
    # targets would be a plausible request that silently changes the population
    # being measured.
    (
        "export_evaluation_targets",
        ExportEvaluationTargetsPayload,
        {"evaluation_set_id": "e", "categories": ["removed"]},
        ("categories",),
    ),
    (
        # invariant: una derivacion que nadie nombro es una que nadie comprobo.
        # Sin modo "todas las que estan sin declarar": esta operacion ESCRIBE
        # la procedencia, y ahi un alcance por defecto es lo contrario de una
        # declaracion.
        "declare_corpus_population",
        DeclareCorpusPopulationPayload,
        {"output_name": ""},
        ("output_name",),
    ),
    (
        # invariant: ocho caracteres de un sha coincidieron con la verdad dos
        # veces en una hora el 2026-11-08 mientras la cosa detras no, asi que
        # un prefijo no se acepta donde se quiere una identidad. El servidor
        # verifica el manifiesto contra ESTE valor antes de leer una fila.
        "declare_exam_population",
        DeclareExamPopulationPayload,
        {
            "manifest_key": "exam-population/sitios/manifest-524f1133208d.json",
            "manifest_sha256": "524f1133208d",
        },
        ("manifest_sha256",),
    ),
    (
        "declare_query_set_provenance",
        DeclareQuerySetProvenancePayload,
        {"query_set_ids": []},
        ("query_set_ids",),
    ),
    (
        # invariant: el par de versiones dejo de identificar una ventana -- 62
        # de 69 llevan mas de una -- asi que se nombran por id, y una repetida
        # escribiria sus terminos dos veces y el recuento dejaria de contar.
        # (Que la lista pueda estar VACIA depende de las tablas, asi que esa
        # negativa es del MODELO y no de este campo: vive en
        # tests/test_the_queries_a_window_asks_about.py, donde se puede
        # afirmar su mensaje.)
        "export_transitions_dataset",
        ExportTransitionsDatasetPayload,
        {"windows": ["w", "w"], "cut": "x", "cut_version": "211"},
        ("windows",),
    ),
    (
        # invariant: pedir una tabla que esta declarada en el ADR y todavia no
        # se escribe se rehusa, no se salta: un lote al que le falta una tabla
        # que se pidio no se distingue de uno completo.
        "export_transitions_dataset",
        ExportTransitionsDatasetPayload,
        {"windows": ["w"], "cut": "x", "cut_version": "211", "tables": ["neighbour_state"]},
        ("tables",),
    ),
    (
        # Un borrado cuyo alcance es un predicado es un borrado que nadie leyo
        # antes de correr. La lista se deriva, se mira y se pasa.
        "retire_evaluation_sets",
        RetireEvaluationSetsPayload,
        {"evaluation_set_ids": []},
        ("evaluation_set_ids",),
    ),
    (
        # Scoring names its arithmetic: there is no default formula a candidate
        # set could be scored with without anyone having chosen it.
        "score_prediction_set",
        ScorePredictionSetPayload,
        {"prediction_set_id": "4244033e-bb05-4222-8472-4ac50655ea49", "scoring_config_id": ""},
        ("scoring_config_id",),
    ),
    (
        # A set is named by its id: a name that is not one counts nothing.
        "summarize_prediction_sets",
        SummarizePredictionSetsPayload,
        {"prediction_set_ids": ["not-a-set"]},
        ("prediction_set_ids",),
    ),
    (
        # A mark says why, or it is not made: the note is what a reader of a
        # superseded window's results is pointed to.
        "supersede_evaluation_sets",
        SupersedeEvaluationSetsPayload,
        {
            "successor_id": "4244033e-bb05-4222-8472-4ac50655ea49",
            "evaluation_set_ids": ["daeb24b8-0000-4000-8000-000000000000"],
            "note": "",
        },
        ("note",),
    ),
    (
        # Sin modo "todas": un alcance que vive en un valor por defecto es un
        # alcance que nadie declaro, y la primera corrida de un "todas" habria
        # alcanzado el holdout sin que nadie escribiera su id.
        "seal_evaluation_groundtruth",
        SealEvaluationGroundtruthPayload,
        {"evaluation_set_ids": []},
        ("evaluation_set_ids",),
    ),
    # invariant: a method's prediction set has to say what produced it. The
    # name identifies the arm and is written on every row, and prediction_set
    # has no column for a method, so a set ingested without it is one nothing
    # downstream can tell apart from another method's.
    # invariant: an alias map is only as trustworthy as the bytes it was read
    # from, so the snapshot has to be named and the operation refuses one with
    # no archive. An empty id would read the aliases of nothing.
    (
        "load_ontology_aliases",
        LoadOntologyAliasesPayload,
        {"ontology_snapshot_id": "   "},
        ("ontology_snapshot_id",),
    ),
    (
        "ingest_method_predictions",
        IngestMethodPredictionsPayload,
        {
            "predictions_path": "/tmp/preds.tsv",
            "embedding_config_id": "cfg",
            "annotation_set_id": "ann",
            "ontology_snapshot_id": "snap",
            "method": {"band": "v211"},
        },
        ("method",),
    ),
    (
        # An unnamed encoder would silently pick nothing to project through.
        # The error is model-level rather than field-level because the rule is
        # between two fields: a blank path with no URI is no address at all, and
        # naming one of the two would suggest the other was not an option.
        "encode_residue_sparse",
        EncodeResidueSparsePayload,
        {"source_embedding_config_id": "cfg", "encoder_artifact_path": "   "},
        (),
    ),
    (
        # A batch with no sequences is a message that reports success having done
        # nothing, and the parent's progress would advance for it.
        "encode_residue_sparse_batch",
        EncodeResidueSparseBatchPayload,
        {
            "source_embedding_config_id": "src",
            "target_embedding_config_id": "tgt",
            "sequence_ids": [1],
            "parent_job_id": "job",
            "encoder_artifact_path": "e.npz",
            "batch_size": 0,
        },
        ("batch_size",),
    ),
    (
        # Two addresses can disagree and nothing downstream could say which was meant.
        "encode_residue_sparse",
        EncodeResidueSparsePayload,
        {
            "source_embedding_config_id": "cfg",
            "encoder_artifact_path": "e.npz",
            "encoder_artifact_uri": "encoders/e.npz",
        },
        (),
    ),
    (
        # A vocabulary with two addresses can disagree, and one with none names nothing to
        # encode with; both are model-level because the rule is between two fields.
        "encode_residue_vocabulary",
        EncodeResidueVocabularyPayload,
        {
            "source_embedding_config_id": "cfg",
            "vocabulary_artifact_path": "v.npz",
            "vocabulary_artifact_uri": "residue-vocabulary/v-0123456789ab.npz",
        },
        (),
    ),
    (
        # A call of zero residues would send no sequence to the model and report success.
        "encode_residue_vocabulary_batch",
        EncodeResidueVocabularyBatchPayload,
        {
            "source_embedding_config_id": "src",
            "target_embedding_config_id": "tgt",
            "vocabulary_artifact_path": "v.npz",
            "sequence_ids": [1],
            "residues_per_call": 0,
        },
        ("residues_per_call",),
    ),
    (
        # A write with no sequences would advance the parent for a shard that indexes nothing.
        "store_residue_codes",
        StoreResidueCodesPayload,
        {
            "parent_job_id": "job",
            "target_embedding_config_id": "tgt",
            "shard_key": "residue-codes/t/1-2-0123456789abcdef.bin",
            "shard_sha256": "0" * 64,
            "sequences": [],
        },
        ("sequences",),
    ),
    (
        # An upload whose message to the server names another shard would index a shard
        # the store does not hold under that key.
        "upload_residue_shard",
        UploadResidueShardPayload,
        {
            "shard_key": "residue-codes/t/1-2-0123456789abcdef.bin",
            "shard_sha256": "0" * 64,
            "store": {
                "parent_job_id": "job",
                "target_embedding_config_id": "tgt",
                "shard_key": "residue-codes/t/1-2-fedcba9876543210.bin",
                "shard_sha256": "1" * 64,
                "sequences": [
                    {"sequence_id": 1, "position": 0, "residue_count": 3, "entry_count": 6}
                ],
            },
        },
        (),
    ),
    (
        # A batch of zero is an infinite loop that reports success.
        "encode_residue_sparse",
        EncodeResidueSparsePayload,
        {
            "source_embedding_config_id": "cfg",
            "encoder_artifact_path": "e.npz",
            "batch_size": 0,
        },
        ("batch_size",),
    ),
    (
        # invariant: the name is written on every candidate row and read back as
        # a key, so whitespace inside it makes one arm come back as two. This is
        # not cosmetic: the arm is what a published number is attributed to.
        "register_ingested_method",
        RegisterIngestedMethodPayload,
        {
            "method_name": "sfjepa recipe cut230",
            "display_name": "d",
            "description": "x",
            "trained_on_annotation_set_id": "set",
        },
        ("method_name",),
    ),
    (
        # A method that cannot say which release it was fitted against cannot be
        # placed on the window it is scored on, and a null there would read as
        # "pretrained, owes no cut" for an arm that owes one.
        "register_ingested_method",
        RegisterIngestedMethodPayload,
        {
            "method_name": "sfjepa-recipe-cut230",
            "display_name": "d",
            "description": "x",
            "trained_on_annotation_set_id": "   ",
        },
        ("trained_on_annotation_set_id",),
    ),
    (
        # invariant: the whole worth of the claim this operation writes is that
        # it names the bytes it was made against. A digest that is not 64 hex
        # characters names no file, so the comparison would be published
        # against an unidentified contract -- which is the state the row exists
        # to replace.
        "verify_window_against_reference",
        VerifyWindowAgainstReferencePayload,
        {
            "evaluation_set_id": "set",
            "contract_path": "contract.json",
            "expected_sha256": "deadbeef",
        },
        ("expected_sha256",),
    ),
    (
        # A blank path reads as "the contract that happens to be at the
        # working directory", and a claim is not allowed to be about whatever
        # was lying there.
        "verify_window_against_reference",
        VerifyWindowAgainstReferencePayload,
        {
            "evaluation_set_id": "set",
            "contract_path": "   ",
            "expected_sha256": "0" * 64,
        },
        ("contract_path",),
    ),
    (
        # A method is named by its id, which derives from its spec: a name derives nothing.
        "run_method",
        RunMethodPayload,
        {
            "method_id": "lab-reader-cut211",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
        },
        ("method_id",),
    ),
    (
        # The inputs are read for one native set, named by its id.
        "export_bundle_inputs",
        ExportBundleInputsPayload,
        {"prediction_set_id": "the native set"},
        ("prediction_set_id",),
    ),
    (
        # Its stage closes the export's job, named by its id.
        "export_segment_encoder_inputs",
        ExportSegmentEncoderInputsPayload,
        {
            "prediction_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "parent_job_id": "the export",
        },
        ("parent_job_id",),
    ),
    # A bundle's input path is relative and plain: it cannot leave the bundle.
    (
        "build_method_bundle",
        BuildMethodBundlePayload,
        {
            "method_code": "term-frequency-direct-reviewed-experimental-container",
            "evaluation_set_id": "4228a366-3dc4-4c30-b4a4-287482a59edf",
            "recipe": {},
            "inputs": [{"path": "../escape.parquet", "uri": "k", "sha256": "0" * 64, "refs": []}],
        },
        ("inputs", 0, "path"),
    ),
]


PAYLOAD_IDS = [case[0] for case in PAYLOAD_NEGATIVE_CASES]


@pytest.mark.parametrize(
    ("op_name", "payload_cls", "bad_payload", "expected_loc"),
    PAYLOAD_NEGATIVE_CASES,
    ids=PAYLOAD_IDS,
)
def test_payload_validation_rejects_malformed(
    op_name: str,
    payload_cls: type[BaseModel],
    bad_payload: dict[str, Any],
    expected_loc: tuple[str | int, ...],
) -> None:
    """Each registered operation's payload rejects a malformed dispatch dict.

    The assertion is intentionally narrow: we only check that
    ``ValidationError`` is raised and (for field-level failures) that
    the expected field is among the reported error locations. We do not
    pin error messages, since pydantic phrasing can vary across minor
    versions.
    """

    with pytest.raises(ValidationError) as exc_info:
        payload_cls.model_validate(bad_payload)

    if expected_loc:
        all_locs = [tuple(err["loc"]) for err in exc_info.value.errors()]
        assert expected_loc in all_locs, (
            f"expected field {expected_loc} in error locs for {op_name}, got {all_locs}"
        )


def test_negative_matrix_covers_every_registered_operation() -> None:
    """The negative-case matrix has at least one entry per registered op
    that has a payload schema.

    The ``ping`` operation is exempt because it has no payload schema
    by design. Any other dispatch name registered in
    :func:`build_operation_registry` that is missing from
    ``PAYLOAD_NEGATIVE_CASES`` should fail this test, so the matrix
    cannot silently drift out of sync with the registry.
    """

    registry = build_operation_registry()
    covered = {case[0] for case in PAYLOAD_NEGATIVE_CASES}
    registered = set(registry._ops.keys())
    exempt = {"ping"}

    missing = (registered - exempt) - covered
    assert not missing, (
        f"operations registered in OperationRegistry but missing from the "
        f"negative-case matrix: {sorted(missing)}"
    )

    spurious = covered - registered
    assert not spurious, (
        f"negative-case matrix entries that do not map to a registered "
        f"operation name: {sorted(spurious)}"
    )


def test_ping_operation_has_no_payload_schema() -> None:
    """``ping`` is the only operation without a payload class.

    Documenting the exemption here makes the gap explicit, so the next
    time a payload-less operation is added the developer has a clear
    template for either wiring a schema or extending the exempt set.
    """

    # PingOperation.execute does not pin a payload type beyond ``dict``;
    # the public surface is the absence of any ``XxxPayload`` import in
    # the module. Mirrored from the audit done for T1.8.
    import protea.core.operations.ping as ping_module
    from protea.core.operations.ping import PingOperation

    payload_attrs = [name for name in dir(ping_module) if name.endswith("Payload")]
    assert payload_attrs == [], (
        f"ping module unexpectedly declares payload classes: {payload_attrs}. "
        "If a schema was added, drop ping from the exempt set in the matrix "
        "test above and add a negative case for it."
    )
    assert PingOperation.name == "ping"
