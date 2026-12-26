"""One arm at several windows: the fields that may differ, listed once, and everything else held.

A threshold pooled over an arm's fitting windows has to be pooled over ONE arm.
Three sets of one arm differ in what each window's opening cut builds (the donor
corpus, the ontology, the query set, the window a native method read, the photo
pins and the instance of its method) and in nothing else; a triple that mixes
two arms is refused, naming the field.
"""

from __future__ import annotations

import copy
import uuid
from typing import Any

import pytest

from protea.core.operating_point import window_fields
from protea.core.operating_point.window_fields import (
    VARIES_BY_WINDOW,
    WINDOW_VARYING_PIN_ROLES,
    ArmAtWindow,
    WindowArmsDiffer,
    assert_one_arm,
    masked_identity,
)

_WINDOWS = ("160-194", "177-205", "194-211")


def _row(window: str, **meta: Any) -> dict[str, Any]:
    """A predicted set of one window, every field set the way the receipt writes it."""
    return {
        "id": uuid.uuid4(),
        "embedding_config_id": "ankh-base",
        "annotation_set_id": f"corpus-{window}",
        "ontology_snapshot_id": f"graph-{window}",
        "query_set_id": f"targets-{window}",
        "limit_per_entry": 30,
        "distance_threshold": None,
        "method_id": None,
        "created_at": "2026-11-28",
        "description": f"the arm at {window}",
        "job_id": uuid.uuid4(),
        "producer_git_sha": "abc",
        "summary": {},
        "meta": {
            "code_revision": "1" * 40,
            "dependency_revisions": {"protea-method": "69ea8af"},
            "search_backend": "numpy",
            "metric": "cosine",
            "aspect_separated_knn": False,
            "expand_votes_to_ancestors": True,
            "exclude_self_neighbour": True,
            "self_exclusion": "accession",
            "donor_policy": {"evidence_codes": ["EXP"]},
            "scoring": {"preset": "embedding_only", "k": 1},
            "job_id": str(uuid.uuid4()),
            **meta,
        },
    }


def _spec(window: str, **changes: Any) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "family": "explainable-units",
        "code": "homology-vote",
        "instance": {"release": int(window.split("-")[0]), "ontology_snapshot_id": window},
        "recipe": {"rule": "bitscore_identity_vote", "denominator": "any_aspect"},
        "pins": [
            {"role": "homology-table", "sha256": window * 4, "refs": [f"homology_table:{window}"]},
            {"role": "photo", "sha256": window * 3, "refs": []},
            {"role": "code", "sha256": "c" * 64, "refs": []},
        ],
        "runtime": "native",
        "explains": True,
    }
    spec.update(changes)
    return spec


def _world_model(window: str, bank: str = "6" * 64, sources: str = "ontology") -> dict[str, Any]:
    """A world model's spec at one window: its two choices in the recipe, its weights and its
    term codes those of the window's opening cut."""
    from protea.core.world_model.definitions import PIN_ROLE, TERM_CODES_PIN_ROLE

    pins = [
        {"role": "embedding-bank", "sha256": bank, "refs": ["embedding_bank:bank"]},
        {"role": PIN_ROLE, "sha256": window * 4, "refs": [f"model_weights:{window}"]},
        {"role": TERM_CODES_PIN_ROLE, "sha256": window * 3, "refs": [f"model_weights:{window}"]},
    ]
    recipe = {"term_code_sources": sources, "latent_loss_weight": "latent_loss_weight_0_25"}
    return _spec(window, code="annotation-world-model", recipe=recipe, pins=pins)


def _arms(**per_window: Any) -> dict[str, ArmAtWindow]:
    return {window: ArmAtWindow(row=_row(window, **per_window)) for window in _WINDOWS}


class TestOneArmAtThreeWindows:
    def test_the_window_fields_may_differ(self) -> None:
        assert_one_arm(_arms())

    def test_a_triple_mixing_two_arms_is_refused_naming_the_field(self) -> None:
        arms = _arms()
        row = copy.deepcopy(dict(arms["177-205"].row))
        row["meta"]["scoring"] = {"preset": "vote_fraction", "k": 5}
        arms["177-205"] = ArmAtWindow(row=row)
        with pytest.raises(WindowArmsDiffer, match="scoring") as refused:
            assert_one_arm(arms)
        assert "vote_fraction" in str(refused.value)

    def test_a_retrieval_depth_is_the_methods_and_not_the_windows(self) -> None:
        arms = _arms()
        row = dict(arms["194-211"].row)
        row["limit_per_entry"] = 5
        arms["194-211"] = ArmAtWindow(row=row)
        with pytest.raises(WindowArmsDiffer, match="limit_per_entry"):
            assert_one_arm(arms)

    def test_an_unrecorded_revision_is_refused_as_the_seal_refuses_it(self) -> None:
        arms = _arms()
        row = copy.deepcopy(dict(arms["160-194"].row))
        del row["meta"]["code_revision"]
        arms["160-194"] = ArmAtWindow(row=row)
        with pytest.raises(ValueError, match="code_revision"):
            assert_one_arm(arms)


class TestTheDonorSetIsComparedThroughItsRule:
    RULE = {"any_of": ["truth"], "all_of": [], "none_of": [], "sample": None}

    def _with_sets(self, rules: dict[str, dict[str, Any]]) -> dict[str, ArmAtWindow]:
        return {
            window: ArmAtWindow(
                row=_row(window, donor_policy={"donor_set_id": f"set-{window}"}),
                donor_rule=rules[window],
            )
            for window in _WINDOWS
        }

    def test_one_rule_declared_at_each_cut_is_one_arm(self) -> None:
        assert_one_arm(self._with_sets(dict.fromkeys(_WINDOWS, self.RULE)))

    def test_another_rule_at_one_window_is_another_arm(self) -> None:
        rules = dict.fromkeys(_WINDOWS, self.RULE)
        rules["194-211"] = {**self.RULE, "any_of": ["truth", "superset"]}
        with pytest.raises(WindowArmsDiffer, match="donor_policy"):
            assert_one_arm(self._with_sets(rules))


class TestAMethodsSpecDropsItsInstanceAndItsDatedPins:
    def _with_specs(self, specs: dict[str, dict[str, Any]]) -> dict[str, ArmAtWindow]:
        return {
            window: ArmAtWindow(row={**_row(window), "method_id": uuid.uuid4()}, spec=specs[window])
            for window in _WINDOWS
        }

    def test_the_instance_and_the_pins_dated_by_the_cut_vary(self) -> None:
        assert {"photo", "homology-table"} <= set(WINDOW_VARYING_PIN_ROLES)
        assert_one_arm(self._with_specs({w: _spec(w) for w in _WINDOWS}))

    def test_a_recipe_that_moves_is_another_method(self) -> None:
        specs = {w: _spec(w) for w in _WINDOWS}
        specs["177-205"] = _spec("177-205", recipe={"rule": "top_hit_identity"})
        with pytest.raises(WindowArmsDiffer, match="method_id"):
            assert_one_arm(self._with_specs(specs))

    def test_a_count_maps_weights_are_fitted_at_each_cut(self) -> None:
        """run_count_map pins the weights it fits at the window's cut; its lexicon is one."""

        def count_map(window: str, lexicon: str = "1" * 64) -> dict[str, Any]:
            pins = [
                {"role": "lexicon", "sha256": lexicon, "refs": ["model_weights:lexicon"]},
                {"role": "lexicon-bank", "sha256": "2" * 64, "refs": ["lexicon_bank:bank"]},
                {"role": "count-map", "sha256": window * 4, "refs": [f"model_weights:{window}"]},
            ]
            return _spec(window, code="count-map-themes", pins=pins)

        assert "count-map" in WINDOW_VARYING_PIN_ROLES
        assert_one_arm(self._with_specs({w: count_map(w) for w in _WINDOWS}))
        specs = {w: count_map(w) for w in _WINDOWS}
        specs["194-211"] = count_map("194-211", lexicon="3" * 64)
        with pytest.raises(WindowArmsDiffer, match="method_id"):
            assert_one_arm(self._with_specs(specs))

    def test_a_heads_weights_are_fitted_at_each_cut(self) -> None:
        """apply_supervised_head pins the head fitted at the window's cut; its bank is one."""
        from protea.core.operations.apply_supervised_head import BANK_ROLE, HEAD_ROLE

        def head(window: str, bank: str = "4" * 64) -> dict[str, Any]:
            pins = [
                {"role": BANK_ROLE, "sha256": bank, "refs": ["embedding_bank:bank"]},
                {"role": HEAD_ROLE, "sha256": window * 4, "refs": [f"model_weights:{window}"]},
            ]
            return _spec(window, code="multilayer-perceptron", pins=pins)

        assert HEAD_ROLE in WINDOW_VARYING_PIN_ROLES
        assert_one_arm(self._with_specs({w: head(w) for w in _WINDOWS}))
        specs = {w: head(w) for w in _WINDOWS}
        specs["194-211"] = head("194-211", bank="5" * 64)
        with pytest.raises(WindowArmsDiffer, match="method_id"):
            assert_one_arm(self._with_specs(specs))

    def test_a_world_model_and_its_term_codes_are_those_of_each_cut(self) -> None:
        """The world model of each window's opening cut, and that cut's term codes, vary."""
        from protea.core.world_model.definitions import PIN_ROLE, TERM_CODES_PIN_ROLE

        assert {PIN_ROLE, TERM_CODES_PIN_ROLE} <= set(WINDOW_VARYING_PIN_ROLES)
        assert_one_arm(self._with_specs({w: _world_model(w) for w in _WINDOWS}))
        specs = {w: _world_model(w) for w in _WINDOWS}
        specs["194-211"] = _world_model("194-211", bank="7" * 64)
        with pytest.raises(WindowArmsDiffer, match="method_id"):
            assert_one_arm(self._with_specs(specs))

    def test_world_models_of_other_term_code_sources_are_other_arms(self) -> None:
        """Rung 12c's first choice is in the recipe: one window's other sources is refused."""
        specs = {w: _world_model(w) for w in _WINDOWS}
        specs["177-205"] = _world_model("177-205", sources="text")
        with pytest.raises(WindowArmsDiffer, match="method_id"):
            assert_one_arm(self._with_specs(specs))

    def test_an_image_run_methods_bundle_is_built_at_each_window(self) -> None:
        """build_method_bundle builds a bundle at each window's instance; its fit is one.

        The spec's pins only: an ingested set also carries ``producer`` and
        ``predictions_sha256``, which still tell its windows apart.
        """
        from protea.core.operations.build_method_bundle import BUNDLE_ROLE

        def image_run(window: str, fit: str = "6" * 64) -> dict[str, Any]:
            pins = [
                {"role": BUNDLE_ROLE, "sha256": window * 4, "refs": [f"model_weights:{window}"]},
                {"role": "own-annotation-ranker", "sha256": fit, "refs": ["model_weights:fit"]},
            ]
            code = "own-annotation-ranker-0123456789ab-container"
            return _spec(window, code=code, runtime="container", pins=pins)

        assert BUNDLE_ROLE in WINDOW_VARYING_PIN_ROLES
        assert_one_arm(self._with_specs({w: image_run(w) for w in _WINDOWS}))
        specs = {w: image_run(w) for w in _WINDOWS}
        specs["194-211"] = image_run("194-211", fit="7" * 64)
        with pytest.raises(WindowArmsDiffer, match="method_id"):
            assert_one_arm(self._with_specs(specs))

    def test_a_pin_not_dated_by_the_cut_must_agree(self) -> None:
        specs = {w: _spec(w) for w in _WINDOWS}
        moved = _spec("160-194")
        moved["pins"][2] = {"role": "code", "sha256": "d" * 64, "refs": []}
        specs["160-194"] = moved
        with pytest.raises(WindowArmsDiffer, match="method_id"):
            assert_one_arm(self._with_specs(specs))


class TestTheMasking:
    def test_the_window_fields_are_masked_and_the_method_fields_kept(self) -> None:
        identity = masked_identity(ArmAtWindow(row=_row("160-194")))
        for name in ("annotation_set_id", "ontology_snapshot_id", "query_set_id"):
            assert identity[name] == VARIES_BY_WINDOW
        assert identity["embedding_config_id"] == "ankh-base"
        assert identity["scoring"] == {"preset": "embedding_only", "k": 1}

    def test_a_single_window_is_trivially_one_arm(self) -> None:
        assert_one_arm({"only": ArmAtWindow(row=_row("only"))})


class TestAnEmbeddingTransformVariesInItsStatistics:
    """The space a transformed search ran in, as its record names it, at three cuts.

    The record is the one a search in a declared space writes under
    ``embedding_transform``: the transform's name, the statistics row and its
    sha256, the population ``n``, the dimension ``d``, the Ledoit-Wolf
    ``shrinkage`` and the directions removed. The identity is read through a
    stand-in for the seal, so the masking is tested on that shape alone.
    """

    @staticmethod
    def _record(window: str, **changes: Any) -> dict[str, Any]:
        start = int(window.split("-")[0])
        record = {
            "name": "whiten",
            "statistics_id": f"statistics-{window}",
            "statistics_sha256": window * 4,
            "n": 500_000 + start,
            "d": 768,
            "shrinkage": start / 10_000,
            "removed_directions": start % 7,
        }
        record.update(changes)
        return record

    def _arms(
        self, monkeypatch: pytest.MonkeyPatch, records: dict[str, dict[str, Any]]
    ) -> dict[str, ArmAtWindow]:
        monkeypatch.setattr(
            window_fields,
            "method_identity",
            lambda row, name: {"embedding_transform": dict(row["meta"]["embedding_transform"])},
        )
        return {
            window: ArmAtWindow(row=_row(window, embedding_transform=records[window]))
            for window in _WINDOWS
        }

    def test_the_statistics_of_each_cut_are_one_arm(self, monkeypatch: pytest.MonkeyPatch) -> None:
        records = {window: self._record(window) for window in _WINDOWS}
        assert_one_arm(self._arms(monkeypatch, records))
        masked = masked_identity(self._arms(monkeypatch, records)["160-194"])
        assert masked["embedding_transform"] == {
            "name": "whiten",
            "statistics_id": VARIES_BY_WINDOW,
            "statistics_sha256": VARIES_BY_WINDOW,
            "n": VARIES_BY_WINDOW,
            "d": 768,
            "shrinkage": VARIES_BY_WINDOW,
            "removed_directions": VARIES_BY_WINDOW,
        }

    @pytest.mark.parametrize(("field", "value"), [("name", "center"), ("d", 1024)])
    def test_another_transform_or_another_space_is_another_arm(
        self, monkeypatch: pytest.MonkeyPatch, field: str, value: Any
    ) -> None:
        records = {window: self._record(window) for window in _WINDOWS}
        records["177-205"] = self._record("177-205", **{field: value})
        with pytest.raises(WindowArmsDiffer, match="embedding_transform"):
            assert_one_arm(self._arms(monkeypatch, records))
