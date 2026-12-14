"""A reading or a comparison declares its rung of the literature ladder, before the read.

The vocabulary is constant in code and pinned here to the platform's one copy of
the semantic model (``protea/core/semantic_model``, read through its one reader):
the rung cards that carry a ladder order, in that order. The copy is pinned to a
release tag of the model, with the commit the tag named and the sha256 of each
vendored file (``tests/test_the_semantic_model_is_vendored.py``). Nothing reads the
model at run time.

Then the declaration itself: unset, a comparison's payload and result are what they
were; set, the job's result carries it, the paired comparisons' serialiser returns
it, and the job's summary names the rung; and every declaration the accepted names
do not allow is refused before anything is read.
"""

from __future__ import annotations

import json
import re
import uuid
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from protea.core import semantic_model
from protea.core.heads.definitions import (
    CANONICAL_EMBEDDING_BASE,
    CANONICAL_POPULATION_OF,
    EVIDENCE_LABEL_RULE,
    HEAD_KINDS,
    LABEL_RULES_OF,
    method_code,
)
from protea.core.heads.evidence_labels import EVIDENCE_GROUPS
from protea.core.ladder_declaration import (
    ADOPTION_ROLES,
    CHOICE_RUNGS,
    COMPARISON_ROLES,
    LABELS,
    READING_VARIANTS,
    RUNG_CONCEPTS,
    STACK_VERSION_RUNGS,
    LadderDeclaration,
)
from protea.core.operations._calibration_payload import PickOnFittingWindowsPayload
from protea.core.operations.compare_paired_panels import (
    ComparePairedPanelsOperation,
    ComparePairedPanelsPayload,
)
from protea.core.operations.read_operating_point import (
    ReadOperatingPointOperation,
    ReadOperatingPointPayload,
    _declared,
)
from protea.services._annotations_paired_helpers import comparison_to_dict
from tests.test_compare_paired_panels import (
    _GUARD_N,
    _run,
    _session,
    _write_reselection_panel,
)

_IDS = {
    "evaluation_result_id": "4b8f0b48-1f0e-4f45-9c43-5d3e21b2a001",
    "baseline_evaluation_result_id": "4b8f0b48-1f0e-4f45-9c43-5d3e21b2a002",
}
_READ = {
    "evaluation_result_id": "4b8f0b48-1f0e-4f45-9c43-5d3e21b2a001",
    "declared_threshold_id": "4b8f0b48-1f0e-4f45-9c43-5d3e21b2a003",
}
_PICK = str(uuid.UUID("4b8f0b48-1f0e-4f45-9c43-5d3e21b2a004"))


@pytest.fixture(scope="module")
def model() -> dict[str, Any]:
    """The rung cards of the vendored model, in ladder order, and its pin record."""
    rungs = [
        {
            "id": rung.id,
            "ladder_order": rung.ladder_order,
            "ladder_position": rung.ladder_position,
            "method_family": rung.method_family,
            "status": rung.status,
        }
        for rung in semantic_model.load().rungs()
    ]
    return {"pin": semantic_model.read_pin(), "rungs": rungs}


class TestTheVocabularyIsTheModels:
    def test_the_rungs_are_the_model_cards_with_a_ladder_order_in_that_order(
        self, model: dict[str, Any]
    ) -> None:
        orders = [rung["ladder_order"] for rung in model["rungs"]]
        assert orders == sorted(orders)
        assert RUNG_CONCEPTS == tuple(rung["id"] for rung in model["rungs"])
        assert all(rung["status"] == "accepted" for rung in model["rungs"])

    def test_the_copy_names_the_release_it_was_vendored_from(self, model: dict[str, Any]) -> None:
        pin = model["pin"]
        assert pin.model == "frapercan/protein-function-prediction-semantic-model"
        assert pin.tag == f"v{pin.version}" and semantic_model.load().version == pin.version
        assert len(pin.commit) == 40 and len(pin.files[0].sha256) == 64

    def test_the_rungs_that_read_a_stack_version_are_rungs_with_a_method(
        self, model: dict[str, Any]
    ) -> None:
        families = {rung["id"]: rung["method_family"] for rung in model["rungs"]}
        assert set(STACK_VERSION_RUNGS) <= set(RUNG_CONCEPTS)
        assert all(families[rung] for rung in STACK_VERSION_RUNGS)

    def test_every_rung_lists_what_it_declares_and_nothing_else_is_listed(self) -> None:
        assert tuple(LABELS) == RUNG_CONCEPTS
        known = set(COMPARISON_ROLES) | set(READING_VARIANTS)
        for rung, rules in LABELS.items():
            assert set(rules) <= known, rung
        assert set(ADOPTION_ROLES) <= set(COMPARISON_ROLES)

    def test_every_choice_is_a_confirmations_label_of_one_rung(self) -> None:
        assert CHOICE_RUNGS["calibration_identity"] == "regime_calibration"
        assert CHOICE_RUNGS["co_annotation_reading"] == "regime_calibration"
        assert CHOICE_RUNGS["order_within_blocks"] == "regime_calibration"
        assert CHOICE_RUNGS["reranker_objective"] == "reranker_over_sources"
        assert CHOICE_RUNGS["mixture_members"] == "stratum_mixture"
        for choice, rung in CHOICE_RUNGS.items():
            assert choice in LABELS[rung]["choice_confirmation"].labels
        # A label two rungs listed would name one rung's choice only.
        listed = [
            label
            for rules in LABELS.values()
            if "choice_confirmation" in rules
            for label in rules["choice_confirmation"].labels
        ]
        assert len(listed) == len(set(listed)) == len(CHOICE_RUNGS)

    def test_the_segment_encoders_roles_are_the_ones_its_card_accepts(self) -> None:
        """Rung 12b's comparisons: against its reference, two lexicons, two corpus sizes.

        The roles its card accepts, in that order; the last two decide nothing.
        """
        card = semantic_model.load().concepts["segment_encoder"]
        (accepted,) = [use.names for use in card.current_names if "lexicon_comparison" in use.names]
        roles = tuple(kind for kind in LABELS["segment_encoder"] if kind in COMPARISON_ROLES)
        assert roles == accepted
        assert roles == ("against_reference", "lexicon_comparison", "data_scale_comparison")
        for role in ("lexicon_comparison", "data_scale_comparison"):
            assert role not in ADOPTION_ROLES
            assert not _declare(rung="segment_encoder", role=role).adopts

    def test_every_choice_is_a_label_its_card_accepts(self) -> None:
        """Every choice a rung declares is an accepted choice label of the adoption rule's card.

        The names gate reads constants, enums and ``Literal`` aliases, not the ladder
        declaration's labels, so this holds the choices to the semantic model.
        """
        card = semantic_model.load().concepts["fitting_window_image_of_the_adoption_rule"]
        (accepted,) = [
            use.names for use in card.current_names if "calibration_identity" in use.names
        ]
        assert set(CHOICE_RUNGS) <= set(accepted)


def _declare(**fields: Any) -> LadderDeclaration:
    return LadderDeclaration.model_validate(fields)


class TestWhatADeclarationMaySay:
    @pytest.mark.parametrize(
        "fields",
        [
            {"rung": "term_frequency", "variant": "literal_variant", "label": "direct"},
            {"rung": "own_annotations", "role": "against_reference"},
            {
                "rung": "homology_vote",
                "variant": "comparison_arm",
                "label": "bitscore_identity_vote_same_aspect_hit_cap_100_by_sequence",
            },
            {"rung": "homology_vote", "variant": "comparison_arm", "label": "level_every_member"},
            {
                "rung": "homology_vote",
                "variant": "comparison_arm",
                "label": "channel_signature_electronic",
            },
            {"rung": "homology_vote", "role": "axis", "label": "breadth_plus_curated_inference"},
            {"rung": "homology_vote", "role": "axis_check", "label": "cross_family"},
            {"rung": "nearest_neighbour", "variant": "mirror_arm"},
            {"rung": "nearest_neighbour", "variant": "comparison_arm", "label": "truth_curated"},
            {
                "rung": "neighbourhood_vote",
                "variant": "comparison_arm",
                "label": "depth_30_kernel_fraction",
            },
            {
                "rung": "search_space_transform",
                "role": "diagnostic",
                "label": "identity_band_30_to_60",
            },
            {
                "rung": "recipe_across_language_models",
                "variant": "comparison_arm",
                "label": "prot_t5_xl_uniref50_whiten",
            },
            {
                "rung": "regime_calibration",
                "variant": "comparison_arm",
                "label": "homology_vote_truth",
                "stack_version": 1,
            },
            {
                "rung": "regime_calibration",
                "role": "sub_source_calibration",
                "label": "nearest_neighbour_curated",
                "stack_version": 2,
            },
            {
                "rung": "calibrated_maximum",
                "role": "comparator",
                "label": "convex_mix_per_aspect",
                "stack_version": 1,
            },
            {"rung": "calibrated_maximum", "role": "coverage_guarantee_cost", "stack_version": 3},
            {
                "rung": "supervised_head",
                "role": "against_reference",
                "label": "multilayer_perceptron",
            },
            {
                "rung": "reranker_over_sources",
                "role": "choice_confirmation",
                "label": "reranker_objective",
                "stack_version": 2,
                "choice_pick_job_id": _PICK,
            },
            {
                "rung": "regime_calibration",
                "role": "choice_confirmation",
                "label": "co_annotation_reading",
                "stack_version": 2,
                "choice_pick_job_id": _PICK,
            },
            {
                "rung": "regime_calibration",
                "role": "choice_confirmation",
                "label": "order_within_blocks",
                "stack_version": 2,
                "choice_pick_job_id": _PICK,
            },
            {
                "rung": "stratum_mixture",
                "role": "choice_confirmation",
                "label": "mixture_members",
                "choice_pick_job_id": _PICK,
            },
            {"rung": "count_map", "role": "against_secondary_reference"},
            {"rung": "segment_encoder", "variant": "recipe_variant"},
            {"rung": "segment_encoder", "role": "lexicon_comparison"},
            {"rung": "segment_encoder", "role": "data_scale_comparison"},
        ],
    )
    def test_the_accepted_names_declare(self, fields: dict[str, Any]) -> None:
        declared = _declare(**fields)
        assert declared.record() == {
            "rung": fields["rung"],
            "role": fields.get("role"),
            "variant": fields.get("variant"),
            "label": fields.get("label"),
            "stack_version": fields.get("stack_version"),
            "choice_pick_job_id": fields.get("choice_pick_job_id"),
        }

    @pytest.mark.parametrize(
        ("fields", "refusal"),
        [
            ({"rung": "rung_13", "role": "against_reference"}, "unknown rung"),
            ({"rung": "own_annotations"}, "never both and never neither"),
            (
                {
                    "rung": "own_annotations",
                    "role": "against_reference",
                    "variant": "recipe_variant",
                },
                "never both",
            ),
            ({"rung": "own_annotations", "role": "verdict"}, "is not one of"),
            ({"rung": "term_frequency", "role": "against_reference"}, "has no 'against_reference'"),
            ({"rung": "count_map", "role": "lexicon_comparison"}, "has no 'lexicon_comparison'"),
            (
                {
                    "rung": "segment_encoder",
                    "role": "data_scale_comparison",
                    "label": "nested_sample",
                },
                "takes no label",
            ),
            (
                {"rung": "term_frequency", "variant": "literal_variant", "label": "naive"},
                "is not a label",
            ),
            (
                {
                    "rung": "homology_vote",
                    "variant": "comparison_arm",
                    "label": "bitscore_vote_some_aspect",
                },
                "is not a label",
            ),
            ({"rung": "nearest_neighbour", "variant": "comparison_arm"}, "names its label"),
            (
                {"rung": "own_annotations", "variant": "recipe_variant", "label": "recipe"},
                "takes no label",
            ),
            (
                {"rung": "own_annotations", "role": "against_reference", "stack_version": 1},
                "reads no stack version",
            ),
            ({"rung": "calibrated_maximum", "role": "against_reference"}, "declare stack_version"),
            (
                {"rung": "calibrated_maximum", "role": "against_reference", "stack_version": 0},
                "greater than or equal to 1",
            ),
            (
                {
                    "rung": "neighbourhood_vote",
                    "role": "choice_confirmation",
                    "label": "depth_and_preset",
                },
                "choice_pick_job_id",
            ),
            (
                {"rung": "count_map", "role": "against_reference", "choice_pick_job_id": _PICK},
                "confirmation only",
            ),
            (
                {
                    "rung": "count_map",
                    "role": "choice_confirmation",
                    "label": "lexicon_variant",
                    "choice_pick_job_id": "a pick",
                },
                "badly formed",
            ),
            # The regime calibration's choices are confirmed on its own rung, with the
            # stack version it reads.
            (
                {
                    "rung": "calibrated_maximum",
                    "role": "choice_confirmation",
                    "label": "order_within_blocks",
                    "stack_version": 2,
                    "choice_pick_job_id": _PICK,
                },
                "has no 'choice_confirmation'",
            ),
            (
                {
                    "rung": "count_map",
                    "role": "choice_confirmation",
                    "label": "co_annotation_reading",
                    "choice_pick_job_id": _PICK,
                },
                "is not a label",
            ),
            (
                {
                    "rung": "regime_calibration",
                    "role": "choice_confirmation",
                    "label": "co_annotation_reading",
                    "choice_pick_job_id": _PICK,
                },
                "declare stack_version",
            ),
            # The mixture's members are confirmed on the stratum mixture's rung, which reads
            # no stack version, and that rung confirms no other choice.
            (
                {
                    "rung": "stratum_mixture",
                    "role": "choice_confirmation",
                    "label": "mixture_members",
                    "stack_version": 3,
                    "choice_pick_job_id": _PICK,
                },
                "reads no stack version",
            ),
            (
                {
                    "rung": "reranker_over_sources",
                    "role": "choice_confirmation",
                    "label": "mixture_members",
                    "stack_version": 2,
                    "choice_pick_job_id": _PICK,
                },
                "is not a label",
            ),
            (
                {
                    "rung": "stratum_mixture",
                    "role": "choice_confirmation",
                    "label": "reranker_objective",
                    "choice_pick_job_id": _PICK,
                },
                "is not a label",
            ),
        ],
    )
    def test_what_the_names_do_not_allow_is_refused(
        self, fields: dict[str, Any], refusal: str
    ) -> None:
        with pytest.raises(ValidationError, match=refusal):
            _declare(**fields)

    @pytest.mark.parametrize(
        "spelling",
        [_PICK.upper(), _PICK.replace("-", ""), "{" + _PICK + "}", "urn:uuid:" + _PICK],
        ids=["upper_case", "no_hyphens", "braces", "urn"],
    )
    def test_a_picks_job_id_is_recorded_in_its_canonical_spelling(self, spelling: str) -> None:
        declared = _declare(
            rung="count_map",
            role="choice_confirmation",
            label="lexicon_variant",
            choice_pick_job_id=spelling,
        )
        assert declared.record()["choice_pick_job_id"] == _PICK

    def test_a_missing_label_is_asked_for_by_the_listed_labels_and_the_built_forms(self) -> None:
        with pytest.raises(ValidationError) as refused:
            _declare(rung="homology_vote", role="axis")
        assert (
            "names its label (one of ['channels'] or the forms "
            "['breadth_(experimental|experimental_or_reviewed|plus_curated_inference)'])"
        ) in str(refused.value)

    def test_a_rung_designed_and_not_built_declares_nothing(self) -> None:
        """Rung 11b is designed and not built: no reading or comparison names it yet."""
        rung = "copy_refine_generate_reader"
        assert LABELS[rung] == {}
        for kind in (*READING_VARIANTS, *COMPARISON_ROLES):
            field = "variant" if kind in READING_VARIANTS else "role"
            with pytest.raises(ValidationError, match=re.escape(f"has no {kind!r}")):
                _declare(rung=rung, **{field: kind})

    def test_the_world_model_declares_its_two_choices_and_their_candidates(self) -> None:
        """Rung 12c picks its term-code sources, then its latent loss weight, on its rung."""
        roles = LABELS["annotation_world_model"]
        assert set(roles) == {"comparison_arm", "against_reference", "choice_confirmation"}
        assert roles["choice_confirmation"].labels == ("term_code_sources", "latent_loss_weight")
        assert roles["comparison_arm"].admits("text_and_ontology")
        assert roles["comparison_arm"].admits("latent_loss_weight_0")
        assert not roles["comparison_arm"].admits("history")
        assert not roles["against_reference"].required
        assert CHOICE_RUNGS["latent_loss_weight"] == "annotation_world_model"
        with pytest.raises(ValidationError, match=re.escape("has no 'recipe_variant'")):
            _declare(rung="annotation_world_model", variant="recipe_variant")


class TestTheBlocksOfAHeadByEvidenceGroup:
    """Rung 10 declares a reading of each block of a head fitted by evidence group.

    Such a head is applied one group's block at a time, each block a method of its own whose
    code names the head and then the group (``protea.core.heads.definitions.method_code``), on
    the canonical embedding base. A reading of a block is labelled by that head and group,
    spelled with underscores. The labels are held to the heads' own definitions, so a head or
    a group they add or rename fails here rather than at a stage's read.
    """

    def test_the_rung_lists_each_block_after_the_two_heads(self) -> None:
        population = CANONICAL_POPULATION_OF[EVIDENCE_LABEL_RULE]
        blocks = tuple(
            method_code(
                kind,
                population,
                EVIDENCE_LABEL_RULE,
                group,
                embedding_config_id=CANONICAL_EMBEDDING_BASE,
            ).replace("-", "_")
            for kind in HEAD_KINDS
            if EVIDENCE_LABEL_RULE in LABEL_RULES_OF[kind]
            for group in EVIDENCE_GROUPS
        )
        assert blocks == tuple(f"multilayer_perceptron_{group}" for group in EVIDENCE_GROUPS)
        rules = LABELS["supervised_head"]
        assert rules["comparison_arm"].labels == (
            "per_term_logistic",
            "multilayer_perceptron",
            *blocks,
        )
        assert rules["comparison_arm"].patterns == ()
        assert rules["against_reference"].labels == ("per_term_logistic", "multilayer_perceptron")

    @pytest.mark.parametrize("group", EVIDENCE_GROUPS)
    def test_a_reading_of_each_block_declares_its_rung(self, group: str) -> None:
        label = f"multilayer_perceptron_{group}"
        payload = {
            **_READ,
            "ladder_declaration": {
                "rung": "supervised_head",
                "variant": "comparison_arm",
                "label": label,
            },
        }
        declared = ReadOperatingPointPayload.model_validate(payload).ladder_declaration
        assert declared is not None and declared.is_reading and not declared.adopts
        assert declared.record() == {
            "rung": "supervised_head",
            "role": None,
            "variant": "comparison_arm",
            "label": label,
            "stack_version": None,
            "choice_pick_job_id": None,
        }
        summary = ReadOperatingPointOperation().summarize_payload(payload)
        assert summary.startswith(f"rung supervised_head, comparison_arm {label}: ")

    @pytest.mark.parametrize(
        ("fields", "refusal"),
        [
            # no_data rows enter no group, so no head has a no_data block.
            (
                {
                    "rung": "supervised_head",
                    "variant": "comparison_arm",
                    "label": "multilayer_perceptron_no_data",
                },
                "is not a label",
            ),
            # The per-term logistic is fitted on the experimental rule alone: it has no block.
            (
                {
                    "rung": "supervised_head",
                    "variant": "comparison_arm",
                    "label": "per_term_logistic_truth",
                },
                "is not a label",
            ),
            (
                {
                    "rung": "supervised_head",
                    "variant": "comparison_arm",
                    "label": "multilayer_perceptron_electronic",
                },
                "is not a label",
            ),
            # A label is spelled with underscores, never as the block's method code.
            (
                {
                    "rung": "supervised_head",
                    "variant": "comparison_arm",
                    "label": "multilayer-perceptron-truth",
                },
                "is not a label",
            ),
            # A comparison against the reference names one of the two heads, not a block.
            (
                {
                    "rung": "supervised_head",
                    "role": "against_reference",
                    "label": "multilayer_perceptron_truth",
                },
                "is not a label",
            ),
            ({"rung": "supervised_head", "variant": "comparison_arm"}, "names its label"),
        ],
    )
    def test_what_is_not_a_blocks_reading_is_refused(
        self, fields: dict[str, Any], refusal: str
    ) -> None:
        with pytest.raises(ValidationError, match=refusal):
            _declare(**fields)


class TestTheRegimeCalibrationsChoices:
    """The regime calibration declares three choices, each picked and confirmed on its rung.

    The calibration identity (local or global); the reading of co-annotation from known
    GO terms (its join and its shrinkage); and the order within the maps' blocks, a
    calibration that keeps the raw order within each block against the plain one.
    """

    def test_the_regime_calibration_lists_its_three_choices(self) -> None:
        rule = LABELS["regime_calibration"]["choice_confirmation"]
        assert rule.labels == (
            "calibration_identity",
            "co_annotation_reading",
            "order_within_blocks",
        )
        assert rule.patterns == ()

    @pytest.mark.parametrize(
        ("choice", "reference", "other"),
        [
            ("co_annotation_reading", "noisy_or_shrinkage_1", "max_shrinkage_10"),
            ("order_within_blocks", "plain", "raw_order_kept_within_blocks"),
        ],
    )
    def test_a_pick_declares_the_choice_and_its_confirmation_names_the_pick(
        self, choice: str, reference: str, other: str
    ) -> None:
        pick = PickOnFittingWindowsPayload.model_validate(
            {
                "choice": choice,
                "candidates": [
                    {"label": reference, "weights_id": str(uuid.uuid4())},
                    {"label": other, "weights_id": str(uuid.uuid4())},
                ],
                "reference": reference,
                "order": [reference, other],
            }
        )
        assert pick.choice_declaration()["choice"] == choice
        confirmation = ComparePairedPanelsPayload.model_validate(
            {
                **_IDS,
                "ladder_declaration": {
                    "rung": "regime_calibration",
                    "role": "choice_confirmation",
                    "label": choice,
                    "stack_version": 2,
                    "choice_pick_job_id": _PICK,
                },
            }
        )
        declared = confirmation.ladder_declaration
        assert declared is not None and declared.adopts
        assert declared.record()["label"] == choice

    def test_a_pick_of_a_choice_no_rung_declares_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="is not a choice") as refused:
            PickOnFittingWindowsPayload.model_validate(
                {
                    "choice": "tie_keeping",
                    "candidates": [
                        {"label": "plain", "weights_id": str(uuid.uuid4())},
                        {"label": "kept", "weights_id": str(uuid.uuid4())},
                    ],
                    "reference": "plain",
                    "order": ["plain", "kept"],
                }
            )
        assert "'co_annotation_reading'" in str(refused.value)
        assert "'order_within_blocks'" in str(refused.value)


class TestTheStratumMixturesChoice:
    """The stratum mixture declares one choice, its members, picked and confirmed on its rung.

    The candidates are mixtures that differ in their members alone; the rung reads no stack
    version, so its confirmation declares none.
    """

    def test_the_stratum_mixture_lists_its_one_choice(self) -> None:
        rule = LABELS["stratum_mixture"]["choice_confirmation"]
        assert rule.labels == ("mixture_members",)
        assert rule.patterns == ()
        assert "stratum_mixture" not in STACK_VERSION_RUNGS

    def test_a_members_pick_declares_the_choice_and_its_confirmation_names_the_pick(
        self,
    ) -> None:
        pick = PickOnFittingWindowsPayload.model_validate(
            {
                "choice": "mixture_members",
                "candidates": [
                    {"label": "without_the_comparators", "weights_id": str(uuid.uuid4())},
                    {"label": "with_the_consensus", "weights_id": str(uuid.uuid4())},
                ],
                "reference": "without_the_comparators",
                "order": ["without_the_comparators", "with_the_consensus"],
            }
        )
        assert pick.choice_declaration()["choice"] == "mixture_members"
        confirmation = ComparePairedPanelsPayload.model_validate(
            {
                **_IDS,
                "ladder_declaration": {
                    "rung": "stratum_mixture",
                    "role": "choice_confirmation",
                    "label": "mixture_members",
                    "choice_pick_job_id": _PICK,
                },
            }
        )
        declared = confirmation.ladder_declaration
        assert declared is not None and declared.adopts
        assert declared.record()["label"] == "mixture_members"
        assert declared.record()["stack_version"] is None


class TestTheDeclarationOnTheTwoOperations:
    def test_a_role_on_a_reading_and_a_variant_on_a_comparison_are_refused(self) -> None:
        with pytest.raises(ValidationError, match="a reading declares a variant"):
            ReadOperatingPointPayload.model_validate(
                {
                    **_READ,
                    "ladder_declaration": {"rung": "own_annotations", "role": "against_reference"},
                }
            )
        with pytest.raises(ValidationError, match="a comparison declares a role"):
            ComparePairedPanelsPayload.model_validate(
                {
                    **_IDS,
                    "ladder_declaration": {"rung": "own_annotations", "variant": "recipe_variant"},
                }
            )
        ok = ReadOperatingPointPayload.model_validate(
            {
                **_READ,
                "ladder_declaration": {"rung": "own_annotations", "variant": "recipe_variant"},
            }
        )
        assert ok.ladder_declaration is not None and ok.ladder_declaration.is_reading

    def test_unset_a_comparison_is_what_it_was_and_set_its_result_carries_it(
        self, tmp_path: Path
    ) -> None:
        _write_reselection_panel(tmp_path)
        declared = {"rung": "reading_of_an_arm", "role": "against_reference"}
        # Two results a selection may read: a role that decides refuses a test
        # (tests/test_a_held_out_test_result_feeds_no_fit_or_selection.py).
        selectable = {"leakage_role": "select"}
        plain = _run(
            tmp_path,
            session=_session(a=selectable, b=selectable),
            min_population=_GUARD_N,
            interval_method="percentile",
        )
        marked = _run(
            tmp_path,
            session=_session(a=selectable, b=selectable),
            min_population=_GUARD_N,
            interval_method="percentile",
            ladder_declaration=declared,
        )
        assert "ladder_declaration" not in plain
        assert marked.pop("ladder_declaration") == _declare(**declared).record()
        start = [e for e in marked.pop("_events") if e[0] == "compare_paired_panels.start"]
        assert start[0][2]["ladder_declaration"]["rung"] == "reading_of_an_arm"
        plain.pop("_events")
        assert marked == plain

    def test_a_readings_result_carries_its_declaration_and_only_then(self) -> None:
        result = {"evaluation_operating_point_id": "x"}
        unset = ReadOperatingPointPayload.model_validate(_READ)
        assert _declared(result, unset) is result
        declared = ReadOperatingPointPayload.model_validate(
            {
                **_READ,
                "ladder_declaration": {
                    "rung": "search_space_transform",
                    "variant": "comparison_arm",
                    "label": "whiten",
                },
            }
        )
        assert _declared(result, declared)["ladder_declaration"]["label"] == "whiten"

    def test_the_paired_comparisons_serialiser_returns_it(self) -> None:
        row = {
            "job_id": "j",
            "evaluation_result_id": "a",
            "baseline_evaluation_result_id": "b",
            "finished_at": None,
            "result": {"ladder_declaration": {"rung": "count_map", "role": "against_reference"}},
        }
        assert comparison_to_dict(row)["ladder_declaration"]["rung"] == "count_map"
        assert comparison_to_dict({**row, "result": {}})["ladder_declaration"] is None

    def test_the_jobs_summary_names_the_rung(self) -> None:
        comparison = ComparePairedPanelsOperation().summarize_payload(
            {
                **_IDS,
                "ladder_declaration": {"rung": "own_annotations", "role": "against_reference"},
            }
        )
        assert comparison.startswith("rung own_annotations, against_reference: 4b8f0b48")
        reading = ReadOperatingPointOperation().summarize_payload(
            {
                **_READ,
                "ladder_declaration": {
                    "rung": "term_frequency",
                    "variant": "literal_variant",
                    "label": "lafa_direct",
                },
            }
        )
        # A payload stored before 2026-11-30 names the label by its earlier name.
        assert reading.startswith("rung term_frequency, literal_variant direct: result")
        assert ComparePairedPanelsOperation().summarize_payload(_IDS).startswith("4b8f0b48")


def test_the_window_page_names_the_roles_the_platform_declares() -> None:
    """The window page restates the roles to name and translate each one.

    ``apps/web/lib/pairedComparison.ts`` cannot import the platform, so it keeps
    its own copy of :data:`COMPARISON_ROLES` and :data:`ADOPTION_ROLES`; a copy
    that drifted would print a new role as its identifier, or say that a role
    which adopts decides nothing. Read off the TypeScript source, in order.
    """
    page = (Path(__file__).resolve().parents[1] / "apps/web/lib/pairedComparison.ts").read_text()
    for name, declared in (
        ("COMPARISON_ROLES", COMPARISON_ROLES),
        ("ADOPTION_ROLES", ADOPTION_ROLES),
    ):
        block = re.search(rf"export const {name} = \[(.*?)\] as const;", page, re.DOTALL)
        assert block is not None, f"pairedComparison.ts no longer declares {name} as read here"
        assert tuple(re.findall(r'"([a-z_]+)"', block.group(1))) == declared


def test_every_role_has_its_words_in_the_five_locales() -> None:
    """The window page names a role in the visitor's locale (``evaluation.paired.roles``).

    A role of :data:`COMPARISON_ROLES` without its words would print its message key,
    and the catalogues are only checked against one another. Each of the five holds
    the words of every role, in display order, and the English ones are the visitor's
    words the semantic model records on its adoption rule for the roles of a comparison
    (the card also records other visitor's words, such as an exploration's verdicts).
    """
    messages = Path(__file__).resolve().parents[1] / "apps/web/messages"
    card = semantic_model.load().concepts["adoption_rule"]
    accepted = {
        name
        for use in card.current_names
        if "visitor's words" in use.where and "roles of a comparison" in use.where
        for name in use.names
    }
    for locale in ("en", "es", "de", "pt", "zh"):
        catalogue = json.loads((messages / f"{locale}.json").read_text(encoding="utf-8"))
        words = catalogue["evaluation"]["paired"]["roles"]
        assert tuple(words) == COMPARISON_ROLES, locale
        if locale == "en":
            assert set(words.values()) == accepted
