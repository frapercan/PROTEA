"""Each label the ladder declares for the full run resolves to a run PROTEA executes today.

A label names a reading, and the reading is a run of PROTEA's operations with some
options. For each label below, the declaration admits it and every option it names is
one the operation's payload accepts, so a reading under it can be produced end to end:

- ``depth_60_<scoring>`` (rung 4, the neighbourhood vote): the search writes 60
  neighbours (``limit_per_entry`` 60) and the scoring reads them at depth 60
  (``max_k_position`` 60);
- ``top_hit_identity`` (rung 2b, a homology variant candidate): ``run_homology_transfer``
  with rule ``top_hit_identity`` and local identity, method code ``homology-top-hit``;
- ``experimental_truth_depth_3`` (rung 3, a literal): the experimental donors' literal
  searched at three neighbours, the query left after retrieval, scored
  ``embedding_only`` at depth 3, under a key apart from the five-neighbour reading's;
- ``depth_<k>_kernel_fraction_fitted_bandwidth`` (rung 4): the kernel fraction under a
  configuration naming a bandwidth fitted on the fitting windows
  (:mod:`protea.core.operations._kernel_bandwidth`, whose fit is tested here too);
- the comparisons reported and never adopted (``reported_only``) that had no label:
  ``literal_against_recipe`` on rungs 0 and 1, ``fantasia_literal_against_ours`` on rung 3,
  and ``<model label>_whiten_against_raw`` on rung 6b, each a ``compare_paired_panels`` of
  two readings its rung declares, through their readings.

Every label declared before stays as it was.
"""

from __future__ import annotations

import itertools
import math
import re
import uuid
from typing import Any

import pytest
from protea_contracts import PredictGOTermsPayload
from pydantic import ValidationError

from protea.core.homology.transfer import rule_code
from protea.core.ladder_declaration import LABELS, LadderDeclaration
from protea.core.operations._donor_recount import (
    KERNEL_BANDWIDTH,
    DepthCut,
    kernel_fraction,
    neighbourhood_request,
)
from protea.core.operations._kernel_bandwidth import (
    LAST_FITTING_CUT,
    check_kernel_fraction_params,
    fit_kernel_bandwidth,
    fitting_window,
    kernel_bandwidth_of,
)
from protea.core.operations._paired_panels_payload import ComparePairedPanelsPayload
from protea.core.operations.run_homology_transfer import RunHomologyTransferPayload
from protea.core.operations.run_own_annotations import (
    RECIPE_OWN_CHANNELS,
    RunOwnAnnotationsPayload,
)
from protea.core.operations.run_term_frequency import RunTermFrequencyPayload
from protea.core.operations.score_prediction_set import ScorePredictionSetPayload
from protea.services._scoring_models import ScoringConfigCreate

_PRESETS = (
    "embedding_only",
    "vote_fraction",
    "similarity_vote",
    "kernel_fraction",
    "kernel_fraction_fitted_bandwidth",
)
_FITTING_WINDOWS = ["160-194", "177-205", "194-211"]
#: The depth a block in these tests was fitted at, as the block names it.
_AT_5 = {"max_k_position": 5}


def _declare(**fields: Any) -> LadderDeclaration:
    return LadderDeclaration.model_validate(fields)


def _search(depth: int, **over: Any) -> PredictGOTermsPayload:
    """A search payload at a depth, its stores named by fresh ids."""
    return PredictGOTermsPayload.model_validate(
        {
            "embedding_config_id": str(uuid.uuid4()),
            "annotation_set_id": str(uuid.uuid4()),
            "ontology_snapshot_id": str(uuid.uuid4()),
            "query_set_id": str(uuid.uuid4()),
            "limit_per_entry": depth,
            "exclude_self_neighbour": True,
            **over,
        }
    )


def _scoring(depth: int) -> ScorePredictionSetPayload:
    return ScorePredictionSetPayload.model_validate(
        {
            "prediction_set_id": str(uuid.uuid4()),
            "scoring_config_id": str(uuid.uuid4()),
            "max_k_position": depth,
        }
    )


def _ledger(k: list[int], d: list[float]) -> dict[str, Any]:
    return {"donor_k_positions": k, "donor_sequence_ranks": list(k), "donor_distances": d}


def test_depth_60_is_the_neighbourhood_votes_contingency_and_runs_at_depth_60() -> None:
    """``depth_60_<scoring>``: written 60 deep, read at 60, every scoring.

    The label stops at 60: a deeper label is refused. The options themselves are not
    capped, so the refusal is the declaration's, not the operations'.
    """
    for preset in _PRESETS:
        declared = _declare(
            rung="neighbourhood_vote", variant="comparison_arm", label=f"depth_60_{preset}"
        )
        assert declared.label == f"depth_60_{preset}"
    with pytest.raises(ValidationError, match="is not a label of a comparison_arm"):
        _declare(
            rung="neighbourhood_vote", variant="comparison_arm", label="depth_90_vote_fraction"
        )
    assert _search(60, aspect_separated_knn=True).limit_per_entry == 60
    assert _scoring(60).max_k_position == 60
    sixty = DepthCut(max_k_position=60)
    deepest = _ledger([1, 60], [0.1, 0.4])
    assert kernel_fraction(deepest, sixty) == pytest.approx((0.5 / 0.6 + 0.5 / 0.9) / 60)
    assert kernel_fraction(deepest, DepthCut(max_k_position=30)) == pytest.approx((0.5 / 0.6) / 30)


def test_top_hit_identity_is_a_homology_variant_candidate_the_transfer_runs() -> None:
    """``top_hit_identity`` on rung 2b's comparison arm is the transfer's top-hit rule."""
    declared = _declare(rung="homology_vote", variant="comparison_arm", label="top_hit_identity")
    assert declared.label == "top_hit_identity"
    with pytest.raises(ValidationError, match="takes no label"):
        _declare(rung="homology_vote", role="against_reference", label="top_hit_identity")
    with pytest.raises(ValidationError, match="is not a label of a choice_confirmation"):
        _declare(
            rung="homology_vote",
            role="choice_confirmation",
            label="top_hit_identity",
            choice_pick_job_id=str(uuid.uuid4()),
        )
    payload = RunHomologyTransferPayload.model_validate(
        {
            "evaluation_set_id": str(uuid.uuid4()),
            "rule": "top_hit_identity",
            "identity": "local",
            "donor_policy": {"evidence_channels": ["truth"], "donor_set_id": str(uuid.uuid4())},
        }
    )
    assert rule_code(payload.rule_of()) == "homology-top-hit"


def test_the_experimental_donors_literal_at_depth_3_has_its_own_key_and_runs() -> None:
    """``experimental_truth_depth_3``: the literal at three neighbours, apart from depth 5."""
    three = _declare(
        rung="nearest_neighbour", variant="literal_variant", label="experimental_truth_depth_3"
    )
    five = _declare(rung="nearest_neighbour", variant="literal_variant", label="experimental_truth")
    assert three.record() != five.record()
    assert three.record() | {"label": "experimental_truth"} == five.record()
    search = _search(
        3,
        self_exclusion="accession_after_retrieval",
        aspect_separated_knn=False,
        donor_policy={"evidence_channels": ["truth"], "donor_set_id": str(uuid.uuid4())},
    )
    assert (search.limit_per_entry, search.self_exclusion) == (3, "accession_after_retrieval")
    assert _scoring(3).max_k_position == 3


def test_a_fitted_bandwidth_preset_is_declared_and_its_configuration_scores_with_it() -> None:
    """``depth_<k>_kernel_fraction_fitted_bandwidth``: a configuration naming the fit runs."""
    declared = _declare(
        rung="neighbourhood_vote",
        variant="comparison_arm",
        label="depth_5_kernel_fraction_fitted_bandwidth",
    )
    assert declared.label.endswith("kernel_fraction_fitted_bandwidth")
    params = {
        "kernel_fraction": {"bandwidth": 0.2, "fitted_on": _FITTING_WINDOWS, "max_k_position": 5}
    }
    config = ScoringConfigCreate.model_validate(
        {
            "name": "kernel_fraction_fitted_bandwidth",
            "formula": "linear",
            "weights": {"neighbor_kernel_fraction": 1.0},
            "params": params,
        }
    )
    five = DepthCut(max_k_position=5)
    request = neighbourhood_request(
        config.weights, {}, five, kernel_bandwidth_of(config.params, five)
    )
    assert request is not None and request.kernel_bandwidth == 0.2
    row = _ledger([1, 3], [0.1, 0.3])
    got = kernel_fraction(row, DepthCut(max_k_position=5), request.kernel_bandwidth)
    assert got == pytest.approx((0.2 / 0.3 + 0.2 / 0.5) / 5)
    assert _scoring(5).max_k_position == 5


def _comparison(declaration: LadderDeclaration, axis: list[str]) -> ComparePairedPanelsPayload:
    """Two readings compared at their declared thresholds, the axis named, under a declaration."""
    return ComparePairedPanelsPayload.model_validate(
        {
            "evaluation_result_id": str(uuid.uuid4()),
            "baseline_evaluation_result_id": str(uuid.uuid4()),
            "operating_point": "fixed",
            "declared_threshold_id": str(uuid.uuid4()),
            "baseline_declared_threshold_id": str(uuid.uuid4()),
            "interval_family": "simultaneous",
            "interval_method": "percentile",
            "method_gate": "through_reading",
            "method_axis": axis,
            "ladder_declaration": declaration.record(),
        }
    )


#: The comparisons the chapter listed with no role: the rung, the label, the reading under
#: test and its baseline as the rung declares them, and the fields the two may differ in.
_REPORTED_ONLY = [
    pytest.param(
        "term_frequency",
        "literal_against_recipe",
        {"variant": "literal_variant", "label": "direct"},
        {"variant": "recipe_variant", "label": "propagated"},
        ["method_id"],
        id="rung-0-literal-against-recipe",
    ),
    pytest.param(
        "own_annotations",
        "literal_against_recipe",
        {"variant": "literal_variant"},
        {"variant": "recipe_variant"},
        ["method_id"],
        id="rung-1-literal-against-recipe",
    ),
    pytest.param(
        "nearest_neighbour",
        "fantasia_literal_against_ours",
        {"variant": "literal_variant", "label": "fantasia"},
        {"variant": "recipe_variant"},
        ["aspect_separated_knn", "donor_policy"],
        id="rung-3-fantasia-literal-against-ours",
    ),
    pytest.param(
        "recipe_across_language_models",
        "prot_t5_xl_uniref50_whiten_against_raw",
        {"variant": "comparison_arm", "label": "prot_t5_xl_uniref50_whiten"},
        {"variant": "comparison_arm", "label": "prot_t5_xl_uniref50"},
        ["embedding_transform"],
        id="rung-6b-whiten-against-raw",
    ),
]


@pytest.mark.parametrize(("rung", "label", "arm", "baseline", "axis"), _REPORTED_ONLY)
def test_a_comparison_with_no_role_before_is_reported_only_and_runs(
    rung: str, label: str, arm: dict[str, str], baseline: dict[str, str], axis: list[str]
) -> None:
    """Each is declared ``reported_only`` under its label, decides nothing, and runs.

    The role names its label on these rungs, both readings are ones the rung declares, and
    ``compare_paired_panels`` takes the declaration with the axis the two readings differ in.
    Deciding nothing, it may read a result on the held-out test.
    """
    declared = _declare(rung=rung, role="reported_only", label=label)
    assert not declared.adopts
    with pytest.raises(ValidationError, match="names its label"):
        _declare(rung=rung, role="reported_only")
    for reading in (arm, baseline):
        assert _declare(rung=rung, **reading).is_reading
    comparison = _comparison(declared, axis)
    assert comparison.ladder_declaration == declared
    assert comparison.method_axis == axis


def test_the_reported_only_labels_are_each_their_rungs_own() -> None:
    """A rung's reported-only label is refused on another rung, and so is the role where none is."""
    with pytest.raises(ValidationError, match="is not a label of a reported_only"):
        _declare(rung="nearest_neighbour", role="reported_only", label="literal_against_recipe")
    with pytest.raises(ValidationError, match="is not a label of a reported_only"):
        _declare(rung="term_frequency", role="reported_only", label="fantasia_literal_against_ours")
    with pytest.raises(ValidationError, match="has no 'reported_only'"):
        _declare(rung="top_hit_identity", role="reported_only", label="literal_against_recipe")


def test_the_literal_and_the_recipe_of_rungs_0_and_1_are_runs_of_their_operations() -> None:
    """Rung 0's literal and recipe are the two term-frequency variants; rung 1's, two channel lists."""
    window = str(uuid.uuid4())
    literal = RunTermFrequencyPayload.model_validate(
        {"evaluation_set_id": window, "population": "reviewed_experimental", "variant": "direct"}
    )
    recipe = RunTermFrequencyPayload.model_validate(
        {
            "evaluation_set_id": window,
            "population": "reviewed_experimental",
            "variant": "propagated",
        }
    )
    assert (literal.variant, recipe.variant) == ("direct", "propagated")
    every_own_channel = RunOwnAnnotationsPayload.model_validate({"evaluation_set_id": window})
    recipe_channels = RunOwnAnnotationsPayload.model_validate(
        {"evaluation_set_id": window, "evidence_channels": list(RECIPE_OWN_CHANNELS)}
    )
    assert every_own_channel.evidence_channels is None
    assert recipe_channels.evidence_channels == list(RECIPE_OWN_CHANNELS)


def test_whiten_against_raw_has_a_key_per_model_apart_from_the_model_against_ankh_base() -> None:
    """Rung 6b's ``whiten`` against raw is labelled by the model, under a key of its own.

    The model against Ankh base takes the bare model label, so a bare label would give the
    two comparisons one key; each model read both ways gets its own ``_whiten_against_raw``.
    The whitened reading is a search under the ``whiten`` transform.
    """
    keys = set()
    for model in ("prot_t5_xl_uniref50", "esm2_t36_3b_ur50d"):
        against_ankh_base = _declare(
            rung="recipe_across_language_models", role="reported_only", label=model
        )
        whiten_against_raw = _declare(
            rung="recipe_across_language_models",
            role="reported_only",
            label=f"{model}_whiten_against_raw",
        )
        keys |= {against_ankh_base.record()["label"], whiten_against_raw.record()["label"]}
    assert len(keys) == 4
    whitened = _search(5, embedding_transform="whiten")
    assert whitened.embedding_transform == "whiten" and _search(5).embedding_transform is None


#: The ladder declaration's vocabulary before these labels (develop at bafc8133), rule by
#: rule: per rung and kind, the listed labels and the patterns, as ``LABELS`` held them.
_BEFORE: dict[str, dict[str, tuple[tuple[str, ...], tuple[str, ...]]]] = {
    "term_frequency": {
        "literal_variant": (("direct",), ()),
        "recipe_variant": (("propagated",), ()),
    },
    "own_annotations": {
        "literal_variant": ((), ()),
        "recipe_variant": ((), ()),
        "against_reference": ((), ()),
    },
    "top_hit_identity": {
        "literal_variant": (("experimental_truth",), ()),
        "recipe_variant": ((), ()),
        "against_reference": ((), ()),
    },
    "homology_vote": {
        "recipe_variant": ((), ()),
        "comparison_arm": (
            (),
            (
                "(bitscore_vote|bitscore_identity_vote)_(any_aspect|same_aspect)(_hit_cap_100)?(_by_sequence)?",
                "level_(experimental|experimental_or_reviewed|plus_curated_inference|every_member)",
                "channel_(truth|curated|phylogenetic|orthology_electronic|reviewed_field_electronic|signature_electronic|no_data)",
            ),
        ),
        "against_reference": ((), ()),
        "axis": (
            ("channels",),
            ("breadth_(experimental|experimental_or_reviewed|plus_curated_inference)",),
        ),
        "choice_confirmation": (("homology_variant",), ()),
        "axis_check": (("cross_family",), ()),
    },
    "nearest_neighbour": {
        "literal_variant": (("fantasia", "reviewed_experimental_truth", "experimental_truth"), ()),
        "recipe_variant": ((), ()),
        "mirror_arm": ((), ()),
        "comparison_arm": (
            (
                "level_experimental_truth_channel",
                "truth",
                "truth_curated",
                "truth_curated_phylogenetic",
                "truth_curated_phylogenetic_orthology_electronic",
                "recipe_channels",
            ),
            ("level_(experimental|experimental_or_reviewed|plus_curated_inference|every_member)",),
        ),
        "against_reference": ((), ()),
        "axis": (("mirror_arm", "level_experimental_truth_channel"), ()),
        "choice_confirmation": (("donor_pool_breadth", "recipe_channels"), ()),
    },
    "neighbourhood_vote": {
        "comparison_arm": (
            (),
            (
                "depth_(1|2|3|5|10|20|30)_(embedding_only|vote_fraction|similarity_vote|kernel_fraction)",
            ),
        ),
        "against_reference": ((), ()),
        "choice_confirmation": (("depth_and_preset",), ()),
    },
    "reading_of_an_arm": {
        "comparison_arm": (("raw", "percentile_rank", "calibrated"), ()),
        "against_reference": ((), ()),
    },
    "search_space_transform": {
        "comparison_arm": (
            (
                "raw",
                "center",
                "standardize",
                "remove_dominant_directions",
                "whiten",
                "whiten_above_storage_noise",
            ),
            (),
        ),
        "literal_variant": (("remove_dominant_directions_fixed_count",), ()),
        "choice_confirmation": (("search_space_transform",), ()),
        "reported_only": (("remove_dominant_directions_fixed_count",), ()),
        "diagnostic": (
            ("identity_band_none", "identity_band_30_to_60", "identity_band_60_to_90"),
            (),
        ),
    },
    "recipe_across_language_models": {
        "comparison_arm": ((), ("[a-z0-9]+(_[a-z0-9]+)*",)),
        "axis": (("reviewed_experimental_against_experimental_donors",), ()),
        "reported_only": ((), ("[a-z0-9]+(_[a-z0-9]+)*",)),
    },
    "regime_calibration": {
        "comparison_arm": (
            ("local", "global"),
            (
                "(own_annotations|homology_vote|nearest_neighbour|prior|own_annotations_ranked|supervised_head|count_map|co_annotation)_(truth|curated|phylogenetic|orthology_electronic|reviewed_field_electronic|signature_electronic|no_data)",
            ),
        ),
        "sub_source_calibration": (
            (),
            (
                "(own_annotations|homology_vote|nearest_neighbour|prior|own_annotations_ranked|supervised_head|count_map|co_annotation)_(truth|curated|phylogenetic|orthology_electronic|reviewed_field_electronic|signature_electronic|no_data)",
            ),
        ),
        "choice_confirmation": (
            ("calibration_identity", "co_annotation_reading", "order_within_blocks"),
            (),
        ),
    },
    "calibrated_maximum": {
        "recipe_variant": ((), ()),
        "comparison_arm": (
            ("identity_weighted_mix", "homology_then_neighbour_cascade", "convex_mix_per_aspect"),
            (),
        ),
        "against_reference": ((), ()),
        "comparator": (
            ("identity_weighted_mix", "homology_then_neighbour_cascade", "convex_mix_per_aspect"),
            (),
        ),
        "against_previous_stack_version": ((), ()),
        "coverage_guarantee_cost": ((), ()),
    },
    "own_annotation_ranker": {
        "recipe_variant": ((), ()),
        "against_reference": ((), ()),
    },
    "supervised_head": {
        "comparison_arm": (
            (
                "per_term_logistic",
                "multilayer_perceptron",
                "multilayer_perceptron_truth",
                "multilayer_perceptron_curated",
                "multilayer_perceptron_phylogenetic",
                "multilayer_perceptron_orthology_electronic",
                "multilayer_perceptron_reviewed_field_electronic",
                "multilayer_perceptron_signature_electronic",
            ),
            (),
        ),
        "against_reference": (("per_term_logistic", "multilayer_perceptron"), ()),
    },
    "reranker_over_sources": {
        "comparison_arm": (
            ("binary", "lambdarank", "weighted_vote_by_out_of_fold_average_precision", "consensus"),
            (),
        ),
        "against_reference": ((), ()),
        "choice_confirmation": (("reranker_objective",), ()),
        "comparator": (("weighted_vote_by_out_of_fold_average_precision", "consensus"), ()),
        "coverage_guarantee_cost": ((), ()),
    },
    "copy_refine_generate_reader": {},
    "count_map": {
        "comparison_arm": (
            (
                "lexico_93k_families_permissive",
                "lexico_93k_families_strict",
                "lexico_93k_themes",
                "lexico_final_families_permissive",
            ),
            (),
        ),
        "against_reference": ((), ()),
        "against_secondary_reference": ((), ()),
        "choice_confirmation": (("lexicon_variant",), ()),
    },
    "segment_encoder": {
        "recipe_variant": ((), ()),
        "against_reference": ((), ()),
        "lexicon_comparison": ((), ()),
        "data_scale_comparison": ((), ()),
    },
    "annotation_world_model": {},
    "stratum_mixture": {
        "recipe_variant": ((), ()),
        "against_reference": ((), ()),
        "choice_confirmation": (("mixture_members",), ()),
        "coverage_guarantee_cost": ((), ()),
    },
}


#: A pattern of literal text and flat groups ``(a|b)``, each group optionally ``?``.
_FLAT_GROUP = re.compile(r"\(([^()]*)\)(\?)?|([^()]+)")


def _expansions(pattern: str) -> list[str] | None:
    """Every label a pattern of literal text and flat groups admits; None for any other."""
    pieces: list[list[str]] = []
    for group, optional, text in _FLAT_GROUP.findall(pattern):
        if text:
            if re.search(r"[\[\]*+?.\\^$]", text):
                return None
            pieces.append([text])
        else:
            pieces.append(group.split("|") + ([""] if optional else []))
    if "".join(match.group(0) for match in _FLAT_GROUP.finditer(pattern)) != pattern:
        return None
    return ["".join(parts) for parts in itertools.product(*pieces)]


def test_every_label_and_kind_declared_before_is_kept() -> None:
    """Every rung and kind declared before is kept, and every label it admitted is admitted.

    A kind that took no label still takes none. A listed label is admitted. A pattern
    is kept as it was, or, when it was widened, every label it admitted is admitted;
    a pattern that admits labels without end (a model's name) is kept as it was.
    """
    widened: list[tuple[str, str, int]] = []
    for rung, kinds in _BEFORE.items():
        for kind, (labels, patterns) in kinds.items():
            rule = LABELS[rung][kind]
            if not labels and not patterns:
                assert not rule.required, (rung, kind)
            for label in labels:
                assert rule.admits(label), (rung, kind, label)
            for pattern in patterns:
                if pattern in rule.patterns:
                    continue
                expanded = _expansions(pattern)
                assert expanded is not None, (rung, kind, pattern)
                for label in expanded:
                    assert rule.admits(label), (rung, kind, label)
                widened.append((rung, kind, len(expanded)))
    assert set(_BEFORE) <= set(LABELS)
    # The patterns widened: rung 4's depths 1-30 under its four scorings, here; and rung 7's
    # sources by channel, eight sources under seven channels, which the world model joined as a
    # calibration source on develop (#1470).
    assert widened == [
        ("neighbourhood_vote", "comparison_arm", 28),
        ("regime_calibration", "comparison_arm", 56),
        ("regime_calibration", "sub_source_calibration", 56),
    ]


class TestTheBandwidthConfiguration:
    def test_without_the_block_the_bandwidth_is_gopredsims(self) -> None:
        two = DepthCut(max_k_position=2)
        assert kernel_bandwidth_of(None, two) == kernel_bandwidth_of({}, two) == KERNEL_BANDWIDTH
        assert KERNEL_BANDWIDTH == 0.5
        request = neighbourhood_request(
            {"neighbor_kernel_fraction": 1.0}, {}, DepthCut(max_k_position=2)
        )
        assert request is not None and request.kernel_bandwidth == 0.5

    @pytest.mark.parametrize(
        ("block", "reason"),
        [
            ({"bandwidth": 0.2, **_AT_5}, "exactly the keys"),
            ({"bandwidth": 0.2, "fitted_on": []} | _AT_5, "at least one"),
            ({"bandwidth": 0.2, "fitted_on": ["211-227"]} | _AT_5, "closes after cut 211"),
            ({"bandwidth": 0.2, "fitted_on": ["194-211", "194-211"]} | _AT_5, "a window twice"),
            ({"bandwidth": 0.2, "fitted_on": ["194->211"]} | _AT_5, "is spelt"),
            ({"bandwidth": 0.2, "fitted_on": ["194-0211"]} | _AT_5, "without a leading zero"),
            ({"bandwidth": 0.2, "fitted_on": ["0-211"]} | _AT_5, "without a leading zero"),
            (
                {"bandwidth": 0.2, "fitted_on": ["\u0661\u0669\u0664-\u0662\u0661\u0661"]} | _AT_5,
                "ASCII",
            ),
            (
                {"bandwidth": 0.2, "fitted_on": ["\uff11\uff19\uff14-\uff12\uff11\uff11"]} | _AT_5,
                "ASCII",
            ),
            ({"bandwidth": 10**400, "fitted_on": ["194-211"]} | _AT_5, "positive finite"),
            ({"bandwidth": 0, "fitted_on": ["194-211"]} | _AT_5, "positive finite"),
            ({"bandwidth": True, "fitted_on": ["194-211"]} | _AT_5, "positive finite"),
            ({"bandwidth": math.inf, "fitted_on": ["194-211"]} | _AT_5, "positive finite"),
            ({"bandwidth": 0.2, "fitted_on": ["194-211"]}, "the depth it was fitted at"),
            (
                {"bandwidth": 0.2, "fitted_on": ["194-211"], **_AT_5, "max_sequence_rank": 5},
                "the depth it was fitted at",
            ),
            ({"bandwidth": 0.2, "fitted_on": ["194-211"], "max_k_position": 0}, "positive integer"),
            (
                {"bandwidth": 0.2, "fitted_on": ["194-211"], "max_k_position": 5.0},
                "positive integer",
            ),
            (
                {"bandwidth": 0.2, "fitted_on": ["194-211"], "max_k_position": True},
                "positive integer",
            ),
            ("0.2", "must be an object"),
        ],
    )
    def test_a_block_that_does_not_name_a_fit_on_the_fitting_windows_is_refused(
        self, block: Any, reason: str
    ) -> None:
        with pytest.raises(ValueError, match=reason):
            check_kernel_fraction_params(block)
        with pytest.raises(ValidationError, match=reason):
            ScoringConfigCreate.model_validate(
                {
                    "name": "refused",
                    "formula": "linear",
                    "weights": {"neighbor_kernel_fraction": 1.0},
                    "params": {"kernel_fraction": block},
                }
            )

    def test_the_last_fitting_cut_is_211(self) -> None:
        assert LAST_FITTING_CUT == 211
        assert [fitting_window(w) for w in _FITTING_WINDOWS] == [(160, 194), (177, 205), (194, 211)]

    def test_the_bandwidth_is_read_only_at_the_depth_it_was_fitted_at(self) -> None:
        """Another depth, or the same number counted in sequences, is refused; no depth reads it."""
        params = {"kernel_fraction": {"bandwidth": 0.2, "fitted_on": ["194-211"], **_AT_5}}
        assert kernel_bandwidth_of(params, DepthCut(max_k_position=5)) == 0.2
        for other in (DepthCut(max_k_position=10), DepthCut(max_sequence_rank=5)):
            with pytest.raises(ValueError, match="a bandwidth fitted at one depth is not another"):
                kernel_bandwidth_of(params, other)
        assert kernel_bandwidth_of(params, None) == 0.2
        by_sequence = {
            "kernel_fraction": {"bandwidth": 0.2, "fitted_on": ["194-211"], "max_sequence_rank": 3}
        }
        assert kernel_bandwidth_of(by_sequence, DepthCut(max_sequence_rank=3)) == 0.2
        with pytest.raises(
            ValueError, match="fitted at max_sequence_rank 3 and this scoring reads"
        ):
            kernel_bandwidth_of(by_sequence, DepthCut(max_k_position=3))


def _synthetic_cell(bandwidth: float, proteins: int = 400) -> list[tuple[dict[str, Any], bool]]:
    """Rows whose gains follow the kernel fraction at ``bandwidth``, deterministically.

    Each protein holds one term per neighbour pattern; a row is gained when its kernel
    fraction at ``bandwidth`` passes a fixed sequence of thresholds, so a larger fraction
    is gained more often.
    """
    rows: list[tuple[dict[str, Any], bool]] = []
    thresholds = [((i * 0.6180339887) % 1.0) for i in range(proteins * 3)]
    patterns = [([1], [0.05]), ([2, 4], [0.3, 0.6]), ([1, 2, 3, 5], [0.1, 0.2, 0.9, 1.2])]
    for p in range(proteins):
        for j, (k, d) in enumerate(patterns):
            scale = 0.5 + (p % 7) / 6
            row = _ledger(k, [x * scale for x in d])
            s = kernel_fraction(row, DepthCut(max_k_position=5), bandwidth)
            assert s is not None
            rows.append((row, s > thresholds[p * 3 + j]))
    return rows


class TestTheFit:
    def test_it_maximises_the_likelihood_of_the_labels(self) -> None:
        cut = DepthCut(max_k_position=5)
        rows = _synthetic_cell(0.3)
        fit = fit_kernel_bandwidth(rows, cut, _FITTING_WINDOWS)

        def likelihood(h: float) -> float:
            total = 0.0
            for row, gained in rows:
                s = kernel_fraction(row, cut, h)
                assert s is not None
                total += math.log(s) if gained else math.log1p(-s)
            return total

        assert fit.log_likelihood == pytest.approx(likelihood(fit.bandwidth), rel=1e-9)
        for h in (fit.bandwidth * 0.9, fit.bandwidth * 1.1, 0.5, 0.05, 5.0):
            assert likelihood(h) <= fit.log_likelihood + 1e-9
        assert (fit.rows, fit.fitted_on, fit.cut) == (len(rows), tuple(_FITTING_WINDOWS), cut)

    def test_it_records_the_value_with_its_windows_and_depth_as_a_configuration_takes_it(
        self,
    ) -> None:
        five = DepthCut(max_k_position=5)
        fit = fit_kernel_bandwidth(_synthetic_cell(0.3), five, ["194-211"])
        params = fit.params()
        assert params == {
            "kernel_fraction": {"bandwidth": fit.bandwidth, "fitted_on": ["194-211"], **_AT_5}
        }
        assert check_kernel_fraction_params(params["kernel_fraction"]) == (
            fit.bandwidth,
            ("194-211",),
            five,
        )
        assert kernel_bandwidth_of(params, five) == fit.bandwidth
        with pytest.raises(ValueError, match="not another depth's"):
            kernel_bandwidth_of(params, DepthCut(max_k_position=10))

    def test_a_window_after_211_is_refused_before_anything_is_read(self) -> None:
        def never() -> Any:
            raise AssertionError("the rows were read")
            yield  # pragma: no cover

        with pytest.raises(ValueError, match="never on a label after cut 211"):
            fit_kernel_bandwidth(never(), DepthCut(max_k_position=5), ["194-211", "211-227"])

    def test_rows_that_do_not_move_with_the_bandwidth_are_left_out(self) -> None:
        cut = DepthCut(max_k_position=5)
        rows = _synthetic_cell(0.3)
        constant = [(_ledger([1, 2], [0.0, 0.0]), False), (_ledger([], []), True)]
        assert fit_kernel_bandwidth(rows + constant, cut, ["194-211"]) == fit_kernel_bandwidth(
            rows, cut, ["194-211"]
        )

    def test_a_maximum_at_an_end_of_the_range_is_refused(self) -> None:
        """Labels that prefer the unweighted vote to every bandwidth name no bandwidth."""
        rows = [(_ledger([1, 2], [1.0, 1.0]), True), (_ledger([1], [1e-6]), False)]
        with pytest.raises(ValueError, match="largest at an end of the searched range"):
            fit_kernel_bandwidth(rows, DepthCut(max_k_position=2), ["194-211"])

    def test_labels_all_one_way_have_no_bandwidth_to_fit(self) -> None:
        rows = [(_ledger([1], [0.2]), True), (_ledger([2], [0.4]), True)]
        with pytest.raises(ValueError, match="all gained or all not gained"):
            fit_kernel_bandwidth(rows, DepthCut(max_k_position=5), ["194-211"])
