"""The annotation world model (rung 12c): its examples, its network, its stages and its fit.

Every test runs on the toy cut of :mod:`tests.helpers.world_model_toy` on the processor.
The port check (``scripts/world_model_port_check.py``) holds the same pieces equal to the
laboratory's code; these tests hold the platform's own promises:

- the modules import without the laboratory's package;
- an example draw is a function of the seed, the cut and the step, the validation set is
  fixed, and an application example hides nothing;
- the twins' rule keeps a twin's tokens out of a training example when asked;
- the losses are finite, differentiable and a function of their draw;
- the calibration's statistics and the stages' nested selection;
- a fit stopped and resumed ends with the weights of the fit that never stopped;
- block design 3.4's selection: the stages' scalars, one rule for the kept weights and the
  chosen steps, the next stage from the chosen weights, and a fit at its lengths that needs no
  validation set and keeps the weights at its ``stop_at``.
"""

from __future__ import annotations

import importlib
import json
import math
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import torch

from protea.core.world_model import definitions, stages, train
from protea.core.world_model.examples import calibration
from protea.core.world_model.examples.batches import ExampleBuilder
from protea.core.world_model.fusion import FusionModel
from protea.core.world_model.network import KIND_NAMES, LossDraws, WorldModel
from protea.core.world_model.train import FitConfig, FitPlan, NullSink, fit
from tests.helpers.world_model_toy import ToyCut, example_inputs, small_configs, toy_cut

MODULES = (
    "protea.core.world_model.apply",
    "protea.core.world_model.codecs",
    "protea.core.world_model.definitions",
    "protea.core.world_model.examples.batches",
    "protea.core.world_model.examples.calibration",
    "protea.core.world_model.examples.graph",
    "protea.core.world_model.examples.masks",
    "protea.core.world_model.examples.state_tables",
    "protea.core.world_model.examples.twins",
    "protea.core.world_model.files",
    "protea.core.world_model.fusion",
    "protea.core.world_model.losses",
    "protea.core.world_model.network",
    "protea.core.world_model.sequence_head",
    "protea.core.world_model.stages",
    "protea.core.world_model.train",
)
USE = ("centroid", "decoding", "latent", "reconstruction", "term_codec", "readback")
BUDGETS = {"terms": 2, "sets": 2, "masked": 3, "masked_continued": 3}


@pytest.fixture(scope="module")
def cut() -> ToyCut:
    return toy_cut()


def _builder(cut: ToyCut, fronts: tuple[str, ...], **changes: object) -> ExampleBuilder:
    _, _, examples = small_configs(fronts)
    neighbours = "neighbours" in fronts
    return ExampleBuilder(
        example_inputs(cut, neighbours=neighbours), replace(examples, **changes), cut=211
    )


def _model(cut: ToyCut, fronts: tuple[str, ...], seed: int = 0) -> WorldModel:
    fusion, world, _ = small_configs(fronts)
    torch.manual_seed(seed)
    codes = torch.as_tensor(cut.frame.codes)
    information = torch.as_tensor(cut.frame.information)
    return WorldModel(FusionModel(fusion, codes, information), cut.frame, world)


class TestTheModules:
    def test_they_import_without_the_laboratory_package(self) -> None:
        for name in MODULES:
            importlib.import_module(name)
        assert not [m for m in sys.modules if m == "sfjepa" or m.startswith("sfjepa.")]

    def test_the_fronts_and_their_laboratory_aliases_line_up(self) -> None:
        assert definitions.DEFAULT_FRONTS == definitions.FRONTS[:4]
        assert set(definitions.FRONTS) <= set(definitions.LABORATORY_FRONT_NAMES.values())


class TestTheExamples:
    def test_a_draw_is_a_function_of_the_seed_the_cut_and_the_step(self, cut: ToyCut) -> None:
        first = _builder(cut, definitions.DEFAULT_FRONTS).batch(3)
        again = _builder(cut, definitions.DEFAULT_FRONTS).batch(3)
        later = _builder(cut, definitions.DEFAULT_FRONTS).batch(4)
        assert torch.equal(first.proteins, again.proteins)
        assert torch.equal(first.kind, again.kind)
        assert torch.equal(torch.cat(first.target_terms), torch.cat(again.target_terms))
        assert not (
            torch.equal(first.proteins, later.proteins)
            and torch.equal(torch.cat(first.target_terms), torch.cat(later.target_terms))
        )

    def test_the_validation_set_is_fixed_and_drawn_from_its_partition(self, cut: ToyCut) -> None:
        builder = _builder(cut, definitions.DEFAULT_FRONTS)
        one, two = list(builder.validation("validation")), list(builder.validation("validation"))
        assert len(one) == len(two) > 0
        for a, b in zip(one, two, strict=True):
            assert torch.equal(a.proteins, b.proteins)
            assert torch.equal(torch.cat(a.context_terms), torch.cat(b.context_terms))
        rows = torch.cat([b.proteins for b in one]).numpy()
        assert set(rows) <= set(cut.partitions["validation"].tolist())

    def test_an_application_example_hides_nothing(self, cut: ToyCut) -> None:
        builder = _builder(cut, definitions.FRONTS)
        rows = np.arange(10)
        (batch,) = builder.application_batches(rows, size=10)
        assert sum(t.numel() for t in batch.target_terms) == 0
        context = {
            (int(r), int(t))
            for rows_a, terms_a in zip(batch.context_rows, batch.context_terms, strict=True)
            for r, t in zip(rows_a, terms_a, strict=True)
        }
        for i, row in enumerate(rows):
            start, end = cut.states.closed_indptr[row], cut.states.closed_indptr[row + 1]
            held = {(i, int(t)) for t in cut.states.closed_indices[start:end]}
            assert held <= context

    def test_without_twins_no_twin_reaches_a_training_example(self, cut: ToyCut) -> None:
        builder = _builder(
            cut, definitions.FRONTS, twin_tokens_in_training="excluded", front_dropout=()
        )
        seen = 0
        for step in range(6):
            batch = builder.batch(step)
            present = batch.neighbour_present
            seen += int(present.sum())
            assert not bool((batch.neighbour_near_identical & present).any())
        assert seen > 0

    def test_the_twin_rule_and_the_fronts_are_named_ones(self, cut: ToyCut) -> None:
        with pytest.raises(ValueError, match="twin rule"):
            _builder(cut, definitions.FRONTS, twin_tokens_in_training="sometimes")
        with pytest.raises(ValueError, match="fronts"):
            _builder(cut, ("sequence", "history"))


class TestTheNetwork:
    def test_the_losses_are_finite_differentiable_and_drawn(self, cut: ToyCut) -> None:
        builder = _builder(cut, definitions.FRONTS)
        model = _model(cut, definitions.FRONTS)
        batch = builder.batch(0)
        values = []
        for _ in range(2):
            torch.manual_seed(5)
            out = model(batch)
            parts, stats = model.losses(
                batch, out, LossDraws(USE, torch.Generator().manual_seed(1), 0, True)
            )
            values.append({k: float(v) for k, v in parts.items()})
        assert values[0] == values[1]
        assert set(values[0]) >= {"decoding", "latent", "reconstruction", "term_codec"}
        assert all(np.isfinite(v) for v in values[0].values())
        assert "reconstruction_target_auc" in stats
        model.zero_grad()
        model.total(parts).backward()
        assert any(p.grad is not None and p.grad.abs().sum() > 0 for p in model.parameters())

    def test_the_slots_are_one_set_per_aspect(self, cut: ToyCut) -> None:
        model = _model(cut, definitions.DEFAULT_FRONTS).eval()
        batch = _builder(cut, definitions.DEFAULT_FRONTS).batch(0)
        with torch.no_grad():
            out = model(batch)
        _, world, _ = small_configs(definitions.DEFAULT_FRONTS)
        assert tuple(out.slots.shape) == (batch.proteins.numel(), 3, world.k, world.d)


class TestTheCalibration:
    def test_the_distance_of_a_sample_to_itself_is_none(self) -> None:
        sample = np.array([1, 2, 2, 3, 5])
        assert calibration.ks_statistic(sample, sample) == 0.0
        assert calibration.ks_statistic(sample, sample + 10) == 1.0

    def test_the_shares_are_the_gainers_kinds(self) -> None:
        assert calibration.mask_shares([(1, 1, 2), (1, 1, 2)]) == (0.25, 0.25, 0.5)
        with pytest.raises(ValueError, match="no gainer"):
            calibration.mask_shares([(0, 0, 0)])

    def test_the_rate_is_the_grid_point_closest_to_the_real_sizes(self) -> None:
        real = np.array([1, 1, 2, 2, 3])
        curve: dict[float, float] = {}
        lam, distance = calibration.fit_lambda(
            lambda lam: real + int(round(lam)), real, (2.0, 0.0, 1.0), curve
        )
        assert (lam, distance) == (0.0, 0.0)
        assert sorted(curve) == [0.0, 1.0, 2.0]

    def test_the_pseudo_gains_are_the_cut_minus_its_rebuilt_past(self, cut: ToyCut) -> None:
        gains = calibration.gain_categories(
            cut.closed_pairs, cut.earlier_pairs, cut.graph, len(cut.vectors)
        )
        assert sum(gains.counts()) > 0
        assert set(gains.pool().tolist()) <= set(range(len(cut.vectors)))
        none = calibration.gain_categories(
            cut.closed_pairs, cut.closed_pairs, cut.graph, len(cut.vectors)
        )
        assert none.counts() == (0, 0, 0)


class TestTheStages:
    def test_the_four_stages_in_order(self) -> None:
        chosen = stages.default_stages(BUDGETS)
        assert tuple(s.name for s in chosen) == stages.STAGE_NAMES
        assert [s.steps for s in chosen] == [2, 2, 3, 3]

    def test_the_stage_criteria_are_block_design_3_4_s(self) -> None:
        criteria = [s.criterion for s in stages.default_stages(BUDGETS)]
        assert criteria == [
            "term_codec",
            "reconstruction_and_term_codec",
            "decoding_by_kind",
            "decoding_by_kind",
        ]
        laboratory = stages.default_stages(BUDGETS, criteria=stages.LABORATORY_CRITERIA)
        assert [s.criterion for s in laboratory] == [
            "term_codec",
            "reconstruction",
            "decoding",
            "decoding",
        ]

    def test_the_length_is_the_smallest_summed_inner_curve(self) -> None:
        masked = stages.default_stages(BUDGETS)[2]
        criterion = masked.criterion
        log_a = [
            {"stage": "masked", "stage_step": k, criterion: v} for k, v in ((1, 3.0), (2, 1.0))
        ]
        log_b = [
            {"stage": "masked", "stage_step": k, criterion: v} for k, v in ((1, 0.5), (2, 3.0))
        ]
        assert stages.chosen_steps(log_a, [masked]) == {"masked": 2}
        assert stages.pooled_steps([log_a, log_b], [masked]) == {"masked": 1}
        (stopped,) = stages.with_lengths([masked], {"masked": 1})
        assert stopped.stop_at == 1


def _fit(
    cut: ToyCut,
    out: Path,
    max_steps: int | None = None,
    lengths: dict[str, int] | None = None,
    validation: bool = True,
    **settings: object,
) -> tuple[WorldModel, dict]:
    builder = _builder(cut, definitions.DEFAULT_FRONTS)
    model = _model(cut, definitions.DEFAULT_FRONTS)
    chosen = stages.with_lengths(stages.default_stages(BUDGETS), lengths or {})
    plan = FitPlan(chosen, builder, builder.validation("validation") if validation else None, 211)
    config = FitConfig(
        batch=8, validate_every=2, log_every=1, checkpoint_every=2, bf16=False, max_steps=max_steps
    )
    return model, fit(model, plan, replace(config, **settings), NullSink(), out)


def _equal(first: dict[str, torch.Tensor], second: dict[str, torch.Tensor]) -> bool:
    return all(torch.equal(a, b) for a, b in zip(first.values(), second.values(), strict=True))


def _scripted(monkeypatch: pytest.MonkeyPatch, values: tuple[float, ...]) -> None:
    """Validations that give the terms stage's criterion these values, in order."""
    figures = iter(values)
    monkeypatch.setattr(train, "validate", lambda *a, **k: {"term_codec": next(figures)})


class TestTheFit:
    def test_a_resumed_fit_ends_where_an_unbroken_one_does(
        self, cut: ToyCut, tmp_path: Path
    ) -> None:
        unbroken, summary = _fit(cut, tmp_path / "unbroken")
        assert summary["done"] and summary["steps_this_call"] == sum(BUDGETS.values()) == 10
        _, first = _fit(cut, tmp_path / "broken", max_steps=5)
        assert not first["done"] and first["steps_this_call"] == 5
        resumed, again = _fit(cut, tmp_path / "broken")
        # The second call runs the five steps left; a restart from zero would run all ten.
        assert again["done"] and again["steps_this_call"] == 5
        for a, b in zip(unbroken.state_dict().values(), resumed.state_dict().values(), strict=True):
            assert torch.equal(a, b)
        record = json.loads((tmp_path / "unbroken" / "world_fit.json").read_text())
        assert record["done"] and (tmp_path / "unbroken" / "model.pt").exists()


class TestTheSelection:
    """Block design 3.4: one rule chooses each stage's step, and the fit keeps those weights."""

    @pytest.mark.parametrize(
        ("values", "step"), [((1.0, 0.99999), 2), ((1.0, 1.0), 1), ((1.0, 2.0), 1)]
    )
    def test_the_kept_step_is_the_argmin_the_log_names(
        self,
        cut: ToyCut,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        values: tuple[float, ...],
        step: int,
    ) -> None:
        # No margin: a smaller value by 1e-5 is a new choice; a tie keeps the earlier step.
        _scripted(monkeypatch, values)
        _, summary = _fit(cut, tmp_path, max_steps=2, validate_every=1)
        terms = stages.default_stages(BUDGETS)[:1]
        assert summary["best"]["terms"]["stage_step"] == step
        assert stages.chosen_steps(summary["log"], terms) == {"terms": step}
        assert summary["chosen"]["terms"] == {
            "stage_step": step,
            "step": step,
            "rule": "argmin",
            "at_bound": step == 2,
        }

    @pytest.mark.parametrize("from_choice", [True, False])
    def test_the_next_stage_starts_from_the_chosen_weights(
        self, cut: ToyCut, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, from_choice: bool
    ) -> None:
        _scripted(monkeypatch, (1.0, 2.0))  # the terms stage chooses its first step
        _fit(cut, tmp_path, max_steps=2, validate_every=1, continue_from_choice=from_choice)
        last = torch.load(tmp_path / "ckpt" / "last.pt", weights_only=False)
        kept = torch.load(tmp_path / "ckpt" / "best-terms.pt", weights_only=False)
        assert (last["state"]["stage"], last["state"]["stage_step"]) == (1, 0)
        # Block design 3.4 starts the sets stage from the terms stage's choice; the
        # laboratory's fit started it from the terms stage's last weights.
        assert _equal(last["model"], kept["model"]) is from_choice

    def test_the_stage_scalars_and_the_kept_weights(self, cut: ToyCut, tmp_path: Path) -> None:
        model, summary = _fit(cut, tmp_path)
        shares = small_configs(definitions.DEFAULT_FRONTS)[2].shares
        kinds = [name for name, _ in KIND_NAMES]
        assert summary["kind_weights"] == dict(zip(kinds, map(float, shares), strict=True))
        assert summary["selection_rule"] == stages.SELECTION_RULE
        weight = model.cfg.weight
        for entry in summary["log"]:
            if entry["stage"] == "sets":
                assert entry["reconstruction_and_term_codec"] == (
                    weight("reconstruction") * entry["reconstruction"]
                    + weight("term_codec") * entry["term_codec"]
                )
            if entry["stage"].startswith("masked"):
                assert math.isfinite(entry["decoding_by_kind"])
        chosen = stages.chosen_steps(summary["log"], stages.default_stages(BUDGETS))
        assert chosen == {name: c["stage_step"] for name, c in summary["chosen"].items()}
        assert chosen == {name: b["stage_step"] for name, b in summary["best"].items()}
        assert summary["model_from"]["stage"] == "masked_continued"
        kept = torch.load(tmp_path / "model.pt", weights_only=False)
        last_best = torch.load(tmp_path / "ckpt" / "best-masked_continued.pt", weights_only=False)
        assert _equal(kept["model"], last_best["model"])
        assert _equal(kept["model"], model.state_dict())

    def test_a_fit_at_its_lengths_needs_no_validation_and_keeps_the_weights_there(
        self, cut: ToyCut, tmp_path: Path
    ) -> None:
        lengths = {"terms": 1, "sets": 2, "masked": 2, "masked_continued": 2}
        model, summary = _fit(cut, tmp_path / "lengths", lengths=lengths, validation=False)
        assert summary["done"] and summary["log"] == [] and summary["best"] == {}
        assert summary["model_from"] == {
            "stage": "masked_continued",
            "stage_step": 2,
            "step": 9,
            "rule": "stop_at",
            "at_bound": False,
        }
        kept = torch.load(tmp_path / "lengths" / "model.pt", weights_only=False)
        assert _equal(kept["model"], model.state_dict())
        # Each schedule spans its stage's bound: the weights at stop_at are those of a fit to
        # the bound stopped after the same steps.
        bound = {**lengths, "masked_continued": 3}
        _fit(cut, tmp_path / "bound", lengths=bound, validation=False, max_steps=7)
        last = torch.load(tmp_path / "bound" / "ckpt" / "last.pt", weights_only=False)
        assert _equal(kept["model"], last["model"])

    def test_what_a_fit_refuses(self, cut: ToyCut, tmp_path: Path) -> None:
        builder = _builder(cut, definitions.DEFAULT_FRONTS)
        model = _model(cut, definitions.DEFAULT_FRONTS)
        config, sink = FitConfig(batch=8, bf16=False), NullSink()
        default = stages.default_stages(BUDGETS)
        validation = builder.validation("validation")
        with pytest.raises(ValueError, match="every stage's length"):
            fit(model, FitPlan(default, builder, None, 211), config, sink, tmp_path / "a")
        bare = SimpleNamespace(device=builder.device, batch=builder.batch)
        with pytest.raises(ValueError, match="calibrated kind shares"):
            fit(model, FitPlan(default, bare, validation, 211), config, sink, tmp_path / "b")
        lengths = stages.with_lengths(default, {"terms": 1})
        with pytest.raises(ValueError, match="patience"):
            plan = FitPlan(lengths, builder, validation, 211)
            fit(model, plan, replace(config, patience=2), sink, tmp_path / "c")
