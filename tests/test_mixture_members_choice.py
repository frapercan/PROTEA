"""The members of a stratum mixture are a choice, picked on the fitting windows.

Rung 13 declares one choice, ``mixture_members``: its candidates are stratum mixtures
that differ in their members alone, and ``pick_on_fitting_windows`` reads each one's
image from its weights, the pooled out-of-fold ``f_micro_w`` per cell at its own
declared threshold that ``fit_stratum_mixture`` records in the declared block. Here each
candidate's weights are a document shaped as the fit writes it, read through a stand-in
for the records' reader, so no database is needed; the integration test
``tests/test_stratum_mixture_operations.py`` picks between two mixtures fitted on the
calibration world.

- The image is the mixture's declared block, cell by cell, and the pick records each
  candidate's members.
- A candidate that is not a stratum mixture, the one-member-per-stratum selector, two
  candidates of one membership, and candidates whose recipes differ in anything but
  their members are refused, each by name; the frames are still compared.
- A stratum mixture is a candidate of no other choice.
"""

from __future__ import annotations

import copy
import uuid
from collections.abc import Iterable
from types import SimpleNamespace
from typing import Any

import pytest

from protea.core.ladder_declaration import CHOICE_RUNGS
from protea.core.operating_point import CELLS
from protea.core.operations import _calibration_records as records
from protea.core.operations import pick_on_fitting_windows as pick
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import ChoiceCandidate
from protea.core.stratum_mixture import LEVELS, RULE_VERSION

WINDOWS = [str(uuid.uuid5(uuid.NAMESPACE_URL, f"fitting-window-{i}")) for i in range(3)]
#: The calibrations the members are read through, by the member they feed.
CALIBRATIONS = {
    name: str(uuid.uuid5(uuid.NAMESPACE_URL, f"calibration-{name}"))
    for name in ("homology", "neighbour", "consensus", "weighted_vote")
}


def _member(name: str, inner: str | None = None) -> dict[str, str]:
    """A member as a mixture's recipe names it: its calibration and the label inside it."""
    return {"out_of_fold_weights_id": CALIBRATIONS[name], "label_in_weights": inner or name}


#: The members every candidate takes, and the two comparators of rung 11a, calibrated
#: maxima whose out-of-fold artifact holds one output named by their weights kind.
BASE = {"homology-vote": _member("homology"), "nearest-neighbour": _member("neighbour")}
CONSENSUS = {"consensus": _member("consensus", "calibrated_maximum")}
WEIGHTED_VOTE = {"weighted-vote": _member("weighted_vote", "calibrated_maximum")}


def _mixture(
    members: dict[str, dict[str, str]], gain: float = 0.0, **changed: Any
) -> dict[str, Any]:
    """A stratum mixture's weights document, as ``fit_stratum_mixture`` writes it.

    Its recipe (``changed`` replaces any key), its image (the declared block's cells, each
    gaining ``gain`` over the base) and what its frame is read from.
    """
    recipe = {
        "combination": (
            "stratum mixture: weights per stratum over calibrated members, pulled toward the "
            "parent stratum's and kept by inner folds"
        ),
        "objective": "information-accretion weighted cross-entropy",
        "weighting": "simplex",
        "levels": list(LEVELS),
        "rule_version": RULE_VERSION,
        "folds": {"count": 5, "seed": "ladder-folds-1", "digest": "d" * 64},
        "fitting_windows": sorted(WINDOWS),
        "members": copy.deepcopy(members),
    }
    recipe.update(changed)
    return {
        "version": "1",
        "kind": "stratum_mixture_weights",
        "name": "a-stratum-mixture",
        "th_step": 0.01,
        "recipe": recipe,
        "fitting_windows": sorted(recipe["fitting_windows"]),
        "fold_assignment": {"digest": recipe["folds"]["digest"]},
        "information_accretion_sets": {window: {"id": f"accretion-{window}"} for window in WINDOWS},
        "cells": {
            cell: {"f_micro_w_rendered": round(0.30 + gain + 0.01 * i, 4)}
            for i, cell in enumerate(CELLS)
        },
    }


def _calibrated_maximum() -> dict[str, Any]:
    """Rung 11a's consensus itself: a calibrated maximum, whose image is its one output."""
    document = _mixture(BASE)
    document["kind"] = "calibrated_maximum"
    document["recipe"] = {"rule": "consensus", "sub_sources": copy.deepcopy(BASE)}
    return document


@pytest.fixture()
def weights(monkeypatch: pytest.MonkeyPatch) -> dict[str, dict[str, Any]]:
    """Weights documents by id, read through a stand-in for the records' reader."""
    held: dict[str, dict[str, Any]] = {}

    def read_fit(_session: Any, _store: Any, weights_id: str, kinds: Iterable[str]) -> Any:
        document = held[str(weights_id)]
        if document["kind"] not in tuple(kinds):
            raise CalibrationRefused(
                f"weights {weights_id} are of kind {document['kind']!r}; this step reads "
                f"{list(kinds)}"
            )
        return SimpleNamespace(
            weights=SimpleNamespace(id=weights_id, kind=document["kind"]), document=document
        )

    monkeypatch.setattr(records, "read_fit", read_fit)
    monkeypatch.setattr(records, "calibration_store", lambda: object())
    return held


def _held(weights: dict[str, dict[str, Any]], **documents: dict[str, Any]) -> dict[str, str]:
    """Each document held under a weights id of its own, by candidate label."""
    ids = {}
    for label, document in documents.items():
        ids[label] = str(uuid.uuid4())
        weights[ids[label]] = document
    return ids


def _pick(choice: str, candidates: dict[str, str], **extra: Any) -> dict[str, Any]:
    """The pick of ``choice`` among ``candidates`` (label to weights id), the first the reference."""
    payload = {
        "choice": choice,
        "candidates": [{"label": c, "weights_id": w, **extra} for c, w in candidates.items()],
        "reference": next(iter(candidates)),
        "order": list(candidates),
    }
    out = pick.PickOnFittingWindowsOperation().execute(None, payload, emit=lambda *_: None)
    return out.result


class TestTheImageIsTheMixturesOwn:
    def test_the_choice_is_the_stratum_mixtures(self) -> None:
        assert CHOICE_RUNGS[pick.MEMBERS_CHOICE] == "stratum_mixture"

    def test_a_mixtures_image_is_its_declared_block(self) -> None:
        assert "stratum_mixture_weights" in pick.IMAGE_KINDS
        document = _mixture(BASE)
        candidate = ChoiceCandidate.model_validate(
            {"label": "without_the_comparators", "weights_id": str(uuid.uuid4())}
        )
        entry, label = pick.image_entry(document, candidate)
        assert entry["cells"] == document["cells"] and label is None

    def test_the_pick_reads_each_mixture_and_records_its_members(
        self, weights: dict[str, dict[str, Any]]
    ) -> None:
        documents = {
            "without_the_comparators": _mixture(BASE),
            "with_the_consensus": _mixture({**BASE, **CONSENSUS}, gain=0.02),
            "with_both_comparators": _mixture({**BASE, **CONSENSUS, **WEIGHTED_VOTE}, gain=0.01),
        }
        ids = _held(weights, **documents)
        result = _pick("mixture_members", ids)
        assert result["choice"] == "mixture_members"
        assert result["pick"]["picked"] == "with_the_consensus"
        for label, document in documents.items():
            assert result["images"][label] == {
                cell: found["f_micro_w_rendered"] for cell, found in document["cells"].items()
            }
            assert result["candidates"][label] == {
                "weights_id": ids[label],
                "kind": "stratum_mixture_weights",
                "label_in_weights": None,
                "members": document["recipe"]["members"],
            }
        assert result["fitting"]["fitting_windows"] == sorted(WINDOWS)

    def test_a_mixture_names_no_label_in_its_weights(
        self, weights: dict[str, dict[str, Any]]
    ) -> None:
        ids = _held(weights, without=_mixture(BASE), along=_mixture({**BASE, **CONSENSUS}))
        with pytest.raises(CalibrationRefused, match="hold one output, not sources"):
            _pick("mixture_members", ids, label_in_weights="consensus")


class TestWhatTheChoiceRefuses:
    def test_a_candidate_that_is_not_a_stratum_mixture(
        self, weights: dict[str, dict[str, Any]]
    ) -> None:
        ids = _held(weights, mixture=_mixture(BASE), consensus=_calibrated_maximum())
        with pytest.raises(CalibrationRefused, match="are not stratum mixtures") as refused:
            _pick("mixture_members", ids)
        assert "'consensus': 'calibrated_maximum'" in str(refused.value)

    def test_the_one_member_per_stratum_selector(self, weights: dict[str, dict[str, Any]]) -> None:
        ids = _held(
            weights,
            mixture=_mixture(BASE),
            selector=_mixture({**BASE, **CONSENSUS}, weighting="one_member_per_stratum"),
        )
        with pytest.raises(CalibrationRefused, match="weighted 'one_member_per_stratum'"):
            _pick("mixture_members", ids)

    def test_two_candidates_of_one_membership(self, weights: dict[str, dict[str, Any]]) -> None:
        """The same calibrations under other member labels are the same members, named."""
        renamed = {"vote": BASE["homology-vote"], "neighbour": BASE["nearest-neighbour"]}
        ids = _held(weights, first=_mixture(BASE), again=_mixture(renamed, gain=0.02))
        with pytest.raises(CalibrationRefused, match="take the same members") as refused:
            _pick("mixture_members", ids)
        assert "'first' and 'again'" in str(refused.value)
        # The refusal names the shared members: each calibration and the label inside it.
        for member in BASE.values():
            shared = f"{member['label_in_weights']!r} of weights {member['out_of_fold_weights_id']}"
            assert shared in str(refused.value)

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            ("combination", "stratum mixture: one weight per row, never pulled"),
            ("rule_version", "2"),
            ("objective", "brier score"),
            ("levels", ["every row", "t0 category and aspect"]),
            ("folds", {"count": 5, "seed": "another-seed", "digest": "e" * 64}),
            ("fitting_windows", sorted(WINDOWS[:2])),
        ],
        ids=["rule", "rule_version", "objective", "strata", "folds", "fitting_windows"],
    )
    def test_candidates_that_differ_in_more_than_their_members(
        self, weights: dict[str, dict[str, Any]], key: str, value: Any
    ) -> None:
        """The recipe key that differs is named, with each candidate's value."""
        ids = _held(
            weights,
            plain=_mixture(BASE),
            other=_mixture({**BASE, **CONSENSUS}, gain=0.02, **{key: value}),
        )
        with pytest.raises(CalibrationRefused, match="differ in more than their members") as why:
            _pick("mixture_members", ids)
        assert f"in ['recipe.{key}']" in str(why.value)
        assert repr(value) in str(why.value)

    def test_candidates_weighted_by_other_accretion_sets(
        self, weights: dict[str, dict[str, Any]]
    ) -> None:
        """The frames are compared as for every choice."""
        other = _mixture({**BASE, **CONSENSUS})
        other["information_accretion_sets"] = {window: {"id": "another"} for window in WINDOWS}
        ids = _held(weights, plain=_mixture(BASE), other=other)
        with pytest.raises(CalibrationRefused, match="fitted on different windows, folds"):
            _pick("mixture_members", ids)

    @pytest.mark.parametrize("choice", ["reranker_objective", "calibration_identity"])
    def test_a_mixture_under_another_choice(
        self, weights: dict[str, dict[str, Any]], choice: str
    ) -> None:
        ids = _held(weights, plain=_mixture(BASE), along=_mixture({**BASE, **CONSENSUS}))
        with pytest.raises(CalibrationRefused, match="whose one choice is 'mixture_members'"):
            _pick(choice, ids)
