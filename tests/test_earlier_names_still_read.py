"""Every earlier name a stored record or a caller cites still reads; every writer writes the current one.

On 2026-11-30 the names carrying a competition's name were renamed by their content
(:mod:`protea.core.earlier_names`). Stored records keep the spelling they were
written with, so each earlier name must resolve where it is read: an operation in
the registry and in ``POST /jobs``, an event in the readers of the producer's
events, a binding rule in a window's stored rules, a regime in a stored accretion
table, a rule set, a variant, a ladder label, a result's frame, a window's mode and
its counts, a route and the evaluator's settings. And nothing new is written under
an earlier name.
"""

from __future__ import annotations

import logging
import uuid
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from protea.api.routers import jobs as jobs_router
from protea.core import earlier_names, own_graph_frame
from protea.core._binding_rule import BINDING_RULES, binding_rule_name, binding_step
from protea.core._end_ontology import EndOntology
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.ia_regimes import (
    DEFAULT_REGIME,
    EVIDENCE_REGIMES,
    EXPERIMENTAL_EVIDENCE_CODES,
    STRICT_EXPERIMENTAL_EVIDENCE,
    regime_spellings,
    resolve_regime,
)
from protea.core.ladder_declaration import LadderDeclaration
from protea.core.method_runtime.parity import ParitySide, check_method_parity
from protea.core.operation_catalog import build_operation_registry
from protea.core.operations import export_bundle_inputs, run_term_frequency
from protea.core.operations._evaluate_prediction_set_payload import (
    RESULT_FRAMES,
    EvaluatePredictionSetPayload,
)
from protea.core.operations._window_on_sample import restricted_stats
from protea.core.operations.compute_information_accretion import (
    ComputeInformationAccretionPayload,
)
from protea.core.window_declarations import (
    OWN_GRAPH_FRAME,
    RULE_SET_ALIASES,
    TruthRules,
    named_truth_rules,
    payload_with_named_rules,
)
from protea.infrastructure.orm.models.annotation.evaluation_result import RESULT_FRAME_CHECK
from protea.infrastructure.orm.models.annotation.evaluation_set import (
    BINDING_RULE_CHECK,
    TRUTH_RULES_CHECK,
)

REGISTRY = build_operation_registry()


# The operation -------------------------------------------------------------------------


def test_the_registry_resolves_the_earlier_name_and_lists_the_current_one() -> None:
    assert REGISTRY.get("run_cafa_evaluation") is REGISTRY.get("evaluate_prediction_set")
    assert REGISTRY.spec("run_cafa_evaluation") == REGISTRY.spec("evaluate_prediction_set")
    assert "evaluate_prediction_set" in REGISTRY.specs()
    assert "run_cafa_evaluation" not in REGISTRY.specs()
    assert REGISTRY.aliases()["run_cafa_evaluation"] == "evaluate_prediction_set"


@contextmanager
def _scope(session: MagicMock) -> Iterator[MagicMock]:
    yield session


def _post(operation: str) -> tuple[int, dict[str, Any]]:
    """POST /jobs, returning the status and the fields the Job row was built with."""
    session = MagicMock()
    session.query.return_value.filter.return_value.with_for_update.return_value.first.return_value = None
    built: dict[str, Any] = {}

    def job(**fields: Any) -> MagicMock:
        built.update(fields)
        return MagicMock(id=uuid.uuid4())

    app = FastAPI()
    app.state.session_factory = MagicMock()
    app.state.amqp_url = "amqp://guest:guest@localhost/"
    app.state.operation_registry = REGISTRY
    app.include_router(jobs_router.router)
    with (
        patch("protea.api.routers.jobs.session_scope", side_effect=lambda _f: _scope(session)),
        patch("protea.api.routers.jobs.publish_job"),
        patch("protea.api.routers.jobs.Job", side_effect=job),
    ):
        response = TestClient(app).post(
            "/jobs", json={"operation": operation, "queue_name": "protea.evaluations"}
        )
    return response.status_code, built


def test_a_job_asked_by_its_earlier_name_is_stored_under_the_current_one() -> None:
    status, built = _post("run_cafa_evaluation")
    assert status == 200
    assert built["operation"] == "evaluate_prediction_set"
    status, built = _post("evaluate_prediction_set")
    assert status == 200 and built["operation"] == "evaluate_prediction_set"


def test_the_job_filter_finds_both_spellings() -> None:
    both = ["evaluate_prediction_set", "run_cafa_evaluation"]
    assert jobs_router._operation_spellings(REGISTRY, "evaluate_prediction_set") == both
    assert jobs_router._operation_spellings(REGISTRY, "run_cafa_evaluation") == both
    assert jobs_router._operation_spellings(REGISTRY, "predict_go_terms") == ["predict_go_terms"]


def test_a_quota_keyed_by_the_earlier_name_still_applies(caplog: pytest.LogCaptureFixture) -> None:
    assert jobs_router._quota_limit({"evaluate_prediction_set": 3}, "evaluate_prediction_set") == 3
    with caplog.at_level(logging.WARNING, logger="protea.api.routers.jobs"):
        assert jobs_router._quota_limit({"run_cafa_evaluation": 7}, "evaluate_prediction_set") == 7
    assert "earlier name" in caplog.text
    assert jobs_router._quota_limit({}, "evaluate_prediction_set") == 0


def test_an_event_is_read_under_both_names() -> None:
    assert earlier_names.event_spellings("evaluate_prediction_set.per_protein_grid_written") == (
        "evaluate_prediction_set.per_protein_grid_written",
        "run_cafa_evaluation.per_protein_grid_written",
    )
    assert earlier_names.event_spellings("run_cafa_evaluation.done") == (
        "evaluate_prediction_set.done",
        "run_cafa_evaluation.done",
    )


def test_the_evaluator_settings_keep_their_earlier_names(caplog: pytest.LogCaptureFixture) -> None:
    from protea.core.operating_point import grid

    with caplog.at_level(logging.WARNING, logger="protea.core.operating_point.grid"):
        # Read by their earlier names as a caller still spelling them would.
        settings = {
            earlier: current
            for earlier, current in earlier_names.SETTINGS.items()
            if current.startswith("EVALUATOR_")
        }
        assert len(settings) == 3
        for earlier, current in settings.items():
            assert getattr(grid, earlier) is getattr(grid, current)
        assert grid.EVALUATOR_NORM == "cafa"
    assert "CAFAEVAL_NORM is deprecated" in caplog.text
    with pytest.raises(AttributeError):
        _ = grid.NOT_A_SETTING  # type: ignore[attr-defined]


# The window: rule set, binding rule, mode, counts --------------------------------------


def test_the_rule_set_resolves_under_its_earlier_name() -> None:
    assert RULE_SET_ALIASES["lafa-frame"] == "own-graph-frame"
    assert (
        named_truth_rules("lafa-frame") is named_truth_rules("own-graph-frame") is OWN_GRAPH_FRAME
    )
    filled = payload_with_named_rules({"truth_rule_set": "lafa-frame", "binding_rule": "cafa"})
    assert filled["truth_rule_set"] == "own-graph-frame"
    assert filled["binding_rule"] == "binding_and_ancestors_t1"


def test_a_stored_binding_rule_reads_under_its_current_name() -> None:
    assert BINDING_RULES == ("descendants_both_ends", "binding_and_ancestors_t1", "none")
    assert binding_rule_name("cafa") == "binding_and_ancestors_t1"
    assert binding_step("cafa", t1_side=True) == binding_step("binding_and_ancestors_t1", True)
    stored = {**OWN_GRAPH_FRAME.as_json(), "binding": "cafa"}
    assert TruthRules.from_json(stored) == OWN_GRAPH_FRAME
    # Both spellings pass the checks the store applies.
    for check in (BINDING_RULE_CHECK, TRUTH_RULES_CHECK):
        assert "'binding_and_ancestors_t1'" in check and "'cafa'" in check
    assert earlier_names.spellings(earlier_names.BINDING_RULES, "binding_and_ancestors_t1") == (
        "binding_and_ancestors_t1",
        "cafa",
    )


def test_two_windows_storing_the_two_spellings_share_their_rules() -> None:
    from protea.core.window_declarations import common_truth_rules

    before = SimpleNamespace(
        id=uuid.uuid4(), truth_rules={**OWN_GRAPH_FRAME.as_json(), "binding": "cafa"}
    )
    after = SimpleNamespace(id=uuid.uuid4(), truth_rules=OWN_GRAPH_FRAME.as_json())
    assert common_truth_rules([before, after]) == OWN_GRAPH_FRAME


def test_the_own_graph_frame_writes_its_current_names() -> None:
    assert OWN_GRAPH_FRAME.binding == own_graph_frame.BINDING_RULE == "binding_and_ancestors_t1"
    ontology = EndOntology(
        live={"GO:0003674": "F", "GO:0005488": "F", "GO:0005515": "F", "GO:1": "P"},
        parents={
            "GO:0005488": frozenset({"GO:0003674"}),
            "GO:0005515": frozenset({"GO:0005488"}),
        },
        alt_ids={},
        replaced_by={},
    )
    inputs = own_graph_frame.OwnGraphInputs(
        ontology, ontology, {"A": {"GO:1"}}, {"A": {"GO:1"}, "B": {"GO:1"}}, {}
    )
    _data, stats = own_graph_frame.own_graph_truth(inputs)
    counts = {key for key in stats if key not in ("terms_of_interest",)}
    assert {"lafa_workflow", "lafa_package"} <= counts
    assert all(key.startswith("own_graph_") for key in counts - {"lafa_workflow", "lafa_package"})


def test_a_window_kept_to_a_sample_inherits_its_parent_under_the_current_names() -> None:
    parent = SimpleNamespace(
        id=uuid.uuid4(),
        groundtruth_sha256="b" * 64,
        stats={
            "mode": "lafa",
            "binding_rule": "cafa",
            "lafa_t1_pairs_after_trim": 5432,
            "lafa_workflow": "CAFA_forever@2ce2457",
        },
    )
    truth = SimpleNamespace(
        data=SimpleNamespace(stats=lambda: {"nk_proteins": 1}), kept={}, outside={}
    )
    sample = SimpleNamespace(id=uuid.uuid4(), content_sha256="c" * 64)
    stats = restricted_stats(parent, truth, sample)  # type: ignore[arg-type]
    assert stats["mode"] == "own_graph" and stats["binding_rule"] == "binding_and_ancestors_t1"
    assert stats["own_graph_t1_pairs_after_trim"] == 5432
    assert "lafa_t1_pairs_after_trim" not in stats
    assert stats["lafa_workflow"] == "CAFA_forever@2ce2457"
    assert (
        earlier_names.stats_value({"lafa_t0_negated_proteins": 2}, "own_graph_t0_negated_proteins")
        == 2
    )


def test_a_stored_window_mode_reads_under_its_current_name() -> None:
    assert earlier_names.current(earlier_names.WINDOW_MODES, "lafa") == "own_graph"
    from protea.api.routers import _graph_reads

    session = MagicMock()

    def execute(clause: Any) -> MagicMock:
        rows = []
        if clause is _graph_reads.QUERIES["evaluation_sets"]:
            rows = [{"id": "w", "mode": "lafa"}]
        elif clause is _graph_reads.QUERIES["accretion"]:
            rows = [{"id": "a", "regime": "lafa"}]
        result = MagicMock()
        result.mappings.return_value.all.return_value = rows
        return result

    session.execute.side_effect = execute
    record = _graph_reads.read_record(session)
    assert record["evaluation_sets"][0]["mode"] == "own_graph"
    assert record["accretion"][0]["regime"] == "experimental_evidence_codes"


# Information accretion -----------------------------------------------------------------


def test_the_evidence_regimes_resolve_under_their_earlier_names() -> None:
    assert DEFAULT_REGIME == "experimental_evidence_codes"
    assert set(EVIDENCE_REGIMES) == {"experimental_evidence_codes", "strict_experimental", "all"}
    assert resolve_regime("lafa") == resolve_regime(DEFAULT_REGIME) == EXPERIMENTAL_EVIDENCE_CODES
    assert resolve_regime("experimental") == STRICT_EXPERIMENTAL_EVIDENCE
    assert regime_spellings("experimental_evidence_codes") == (
        "experimental_evidence_codes",
        "lafa",
    )
    payload = ComputeInformationAccretionPayload(
        ontology_snapshot_id=str(uuid.uuid4()),
        annotation_set_id=str(uuid.uuid4()),
        evidence_regime="lafa",
    )
    assert payload.evidence_regime == "experimental_evidence_codes"


# The result frame ----------------------------------------------------------------------


def test_the_result_frame_reads_its_earlier_spelling() -> None:
    assert RESULT_FRAMES == ("parity", "internal")
    base = {"evaluation_set_id": str(uuid.uuid4()), "prediction_set_id": str(uuid.uuid4())}
    assert EvaluatePredictionSetPayload.model_validate({**base, "frame": "lafa"}).frame == "parity"
    assert (
        EvaluatePredictionSetPayload.model_validate({**base, "frame": "parity"}).frame == "parity"
    )
    with pytest.raises(ValueError):
        EvaluatePredictionSetPayload.model_validate({**base, "frame": "board"})
    assert RESULT_FRAME_CHECK == "frame IS NULL OR frame IN ('parity', 'internal', 'lafa')"


# Term frequency, method codes and the ladder -------------------------------------------


def test_the_term_frequency_variant_reads_its_earlier_name() -> None:
    payload = run_term_frequency.RunTermFrequencyPayload.model_validate(
        {
            "evaluation_set_id": str(uuid.uuid4()),
            "population": "reviewed_experimental",
            "variant": "lafa_direct",
        }
    )
    assert payload.variant == "direct"
    assert run_term_frequency.method_code(payload) == "term-frequency-direct-reviewed-experimental"


@pytest.mark.parametrize(
    ("earlier", "current"),
    [
        ("term-frequency-lafa-direct", "term-frequency-direct-reviewed-experimental"),
        (
            "term-frequency-lafa-direct-container",
            "term-frequency-direct-reviewed-experimental-container",
        ),
        ("own-annotations-nonexp-lafa", "own-annotations-nonexp-own-graph"),
        ("own-annotations-recipe-channels-lafa", "own-annotations-recipe-channels-own-graph"),
        (
            "own-annotations-recipe-channels-lafa-container",
            "own-annotations-recipe-channels-own-graph-container",
        ),
        ("count-map-themes-lexico-93k-lafa", "count-map-themes-lexico-93k-own-graph"),
        (
            "count-map-families-permissive-lexico-93k-lafa-accession-grid",
            "count-map-families-permissive-lexico-93k-own-graph-accession-grid",
        ),
    ],
)
def test_an_earlier_method_code_names_its_successor(earlier: str, current: str) -> None:
    assert earlier_names.method_code_successor(earlier) == current
    assert earlier_names.method_code_successor(current) is None


def _native_spec(code: str) -> MethodSpec:
    return MethodSpec(
        family=Family.EXPLAINABLE_UNITS,
        code=code,
        instance=InstanceCut(211, uuid.UUID("5c1a2b3c-0000-4000-8000-000000000211")),
        recipe={"score": 1.0},
        pins=(Pin("photo", "a" * 64),),
        runtime="native",
        explains=True,
    )


def test_the_export_rebuilds_a_set_under_the_code_its_method_row_stores() -> None:
    """A set its native operation wrote before the rename is the method the operation
    rebuilds today under the spelling the set's method row stores; any other stored code
    leaves the rebuilt spec as it is, and the export refuses it as another method."""
    rebuilt = _native_spec("own-annotations-recipe-channels-own-graph")
    earlier = SimpleNamespace(code="own-annotations-recipe-channels-lafa")
    stored = export_bundle_inputs.spec_as_stored(rebuilt, earlier)  # type: ignore[arg-type]
    assert stored.code == earlier.code
    assert (stored.recipe, stored.pins, stored.instance) == (
        rebuilt.recipe,
        rebuilt.pins,
        rebuilt.instance,
    )
    assert stored.method_id == _native_spec(earlier.code).method_id != rebuilt.method_id
    for other in ("own-annotations-recipe-channels-own-graph", "own-annotations-nonexp-lafa"):
        unchanged = export_bundle_inputs.spec_as_stored(rebuilt, SimpleNamespace(code=other))  # type: ignore[arg-type]
        assert unchanged is rebuilt


def test_the_export_writes_a_stored_variant_under_its_current_name() -> None:
    """The image-run method's recipe is the native operation's as it writes it today."""
    stored = SimpleNamespace(recipe={"variant": "lafa_direct", "population": "reviewed"})
    assert export_bundle_inputs.current_recipe(stored) == {  # type: ignore[arg-type]
        "variant": "direct",
        "population": "reviewed",
    }
    for recipe in ({"variant": "propagated"}, {"score": 1.0}):
        assert export_bundle_inputs.current_recipe(SimpleNamespace(recipe=recipe)) == recipe  # type: ignore[arg-type]


def test_parity_compares_a_set_under_its_current_code_and_states_the_spelling() -> None:
    """A side read under its current code compares as that code; the report states the
    resolution, which is not a difference."""
    rows = (("P1", "GO:0000001", "P", 0.5),)
    facts = {"instance_release": 211, "evaluation_set_id": "w", "annotation_set_id": "a"}
    facts |= {"ontology_snapshot_id": "s", "population": "p"}
    method_id = "0b4f2a6e-1c2d-5e3f-8a9b-0c1d2e3f4a5b"
    native = ParitySide(
        "term-frequency-direct-reviewed-experimental",
        "9c7d8e1f-2a3b-5c4d-8e5f-6a7b8c9d0e1f",
        rows,
        facts,
        earlier_code="term-frequency-lafa-direct",
    )
    receipt = {"image_digest": "sha256:" + "e" * 64, "bundle_sha256": "b" * 64}
    image = ParitySide(
        "term-frequency-direct-reviewed-experimental-container",
        method_id,
        rows,
        facts,
        {**receipt, "method_id": method_id},
    )
    report = check_method_parity(native, image)
    assert report.equal, report.document()
    assert report.document()["earlier_codes"] == {
        "native": {
            "earlier": "term-frequency-lafa-direct",
            "current": "term-frequency-direct-reviewed-experimental",
        }
    }


@pytest.mark.parametrize(
    ("rung", "kind", "earlier", "current"),
    [
        ("term_frequency", "variant", "lafa_direct", "direct"),
        ("top_hit_identity", "variant", "cafa5", "experimental_truth"),
        ("nearest_neighbour", "variant", "lafa", "reviewed_experimental_truth"),
        ("nearest_neighbour", "variant", "cafa5", "experimental_truth"),
        (
            "recipe_across_language_models",
            "role",
            "lafa_literal_against_cafa5_literal",
            "reviewed_experimental_against_experimental_donors",
        ),
    ],
)
def test_a_ladder_label_is_recorded_under_its_current_name(
    rung: str, kind: str, earlier: str, current: str
) -> None:
    within = {"variant": "literal_variant"} if kind == "variant" else {"role": "axis"}
    for label in (earlier, current):
        declared = LadderDeclaration.model_validate({"rung": rung, "label": label, **within})
        assert declared.label == current
        assert declared.record()["label"] == current


# The route -----------------------------------------------------------------------------


def test_the_three_column_export_answers_on_both_routes() -> None:
    from protea.api.routers import embeddings

    app = FastAPI()
    app.include_router(embeddings.router)
    schema = app.openapi()["paths"]
    current = "/embeddings/prediction-sets/{set_id}/predictions-three-columns.tsv"
    earlier = "/embeddings" + next(iter(earlier_names.ROUTES))
    assert "get" in schema[current] and not schema[current]["get"].get("deprecated")
    assert schema[earlier]["get"]["deprecated"] is True


# Nothing new is written under an earlier name ------------------------------------------


def test_no_writer_spells_an_earlier_name() -> None:
    """The writers' own vocabularies hold the current names only."""
    vocabularies = Counter(
        {
            "binding rules": len(set(BINDING_RULES) & set(earlier_names.BINDING_RULES)),
            "regimes": len(set(EVIDENCE_REGIMES) & set(earlier_names.EVIDENCE_REGIMES)),
            "frames": len(set(RESULT_FRAMES) & set(earlier_names.RESULT_FRAMES)),
            "operations": len(set(REGISTRY.specs()) & set(earlier_names.OPERATIONS)),
        }
    )
    assert sum(vocabularies.values()) == 0, vocabularies
