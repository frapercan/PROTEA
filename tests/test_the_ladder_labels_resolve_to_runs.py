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
  (:mod:`protea.core.operations._kernel_bandwidth`, whose fit is tested here too).

Every label declared before stays as it was.
"""

from __future__ import annotations

import math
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
from protea.core.operations.run_homology_transfer import RunHomologyTransferPayload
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
    """``depth_60_<scoring>``: written 60 deep, read at 60, every scoring; deeper is refused."""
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
    params = {"kernel_fraction": {"bandwidth": 0.2, "fitted_on": _FITTING_WINDOWS}}
    config = ScoringConfigCreate.model_validate(
        {
            "name": "kernel_fraction_fitted_bandwidth",
            "formula": "linear",
            "weights": {"neighbor_kernel_fraction": 1.0},
            "params": params,
        }
    )
    request = neighbourhood_request(
        config.weights, {}, DepthCut(max_k_position=5), kernel_bandwidth_of(config.params)
    )
    assert request is not None and request.kernel_bandwidth == 0.2
    row = _ledger([1, 3], [0.1, 0.3])
    got = kernel_fraction(row, DepthCut(max_k_position=5), request.kernel_bandwidth)
    assert got == pytest.approx((0.2 / 0.3 + 0.2 / 0.5) / 5)
    assert _scoring(5).max_k_position == 5


def test_every_label_declared_before_is_kept() -> None:
    """The labels and forms the ladder held before stay admitted, so stored keys resolve."""
    kept = {
        ("neighbourhood_vote", "comparison_arm"): [
            "depth_30_kernel_fraction",
            "depth_1_embedding_only",
        ],
        ("homology_vote", "comparison_arm"): [
            "bitscore_identity_vote_any_aspect",
            "bitscore_vote_same_aspect_hit_cap_100_by_sequence",
            "level_every_member",
            "channel_truth",
        ],
        ("nearest_neighbour", "literal_variant"): [
            "fantasia",
            "reviewed_experimental_truth",
            "experimental_truth",
        ],
    }
    for (rung, kind), labels in kept.items():
        for label in labels:
            assert LABELS[rung][kind].admits(label), (rung, kind, label)


class TestTheBandwidthConfiguration:
    def test_without_the_block_the_bandwidth_is_gopredsims(self) -> None:
        assert kernel_bandwidth_of(None) == kernel_bandwidth_of({}) == KERNEL_BANDWIDTH == 0.5
        request = neighbourhood_request(
            {"neighbor_kernel_fraction": 1.0}, {}, DepthCut(max_k_position=2)
        )
        assert request is not None and request.kernel_bandwidth == 0.5

    @pytest.mark.parametrize(
        ("block", "reason"),
        [
            ({"bandwidth": 0.2}, "exactly the keys"),
            ({"bandwidth": 0.2, "fitted_on": []}, "at least one"),
            ({"bandwidth": 0.2, "fitted_on": ["211-227"]}, "closes after cut 211"),
            ({"bandwidth": 0.2, "fitted_on": ["194-211", "194-211"]}, "names a window twice"),
            ({"bandwidth": 0.2, "fitted_on": ["194->211"]}, "is spelt"),
            ({"bandwidth": 0, "fitted_on": ["194-211"]}, "positive finite"),
            ({"bandwidth": True, "fitted_on": ["194-211"]}, "positive finite"),
            ({"bandwidth": math.inf, "fitted_on": ["194-211"]}, "positive finite"),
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
        assert not fit.at_bound
        assert (fit.rows, fit.fitted_on) == (len(rows), tuple(_FITTING_WINDOWS))

    def test_it_records_the_value_with_its_windows_as_a_configuration_takes_it(self) -> None:
        fit = fit_kernel_bandwidth(_synthetic_cell(0.3), DepthCut(max_k_position=5), ["194-211"])
        params = fit.params()
        assert params == {"kernel_fraction": {"bandwidth": fit.bandwidth, "fitted_on": ["194-211"]}}
        assert kernel_bandwidth_of(params) == fit.bandwidth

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

    def test_labels_all_one_way_have_no_bandwidth_to_fit(self) -> None:
        rows = [(_ledger([1], [0.2]), True), (_ledger([2], [0.4]), True)]
        with pytest.raises(ValueError, match="all gained or all not gained"):
            fit_kernel_bandwidth(rows, DepthCut(max_k_position=5), ["194-211"])
