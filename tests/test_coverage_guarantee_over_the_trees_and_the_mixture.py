"""The coverage guarantee over the trees' set and over the stratum mixture's set.

The guarantee completes the recipe's final arm at the thresholds its fit declared: the
calibrated maximum's, and the trees over the sources' (rung 11a) or the stratum
mixture's (rung 13) when one of them is the final arm. Its thresholds are read by the
path every reading takes (``load_declared_threshold_for``), so the completed set must
have been applied from those weights. Here:

- the final kinds are the three fits that can end a recipe, each declaring thresholds
  that its sets are read at; on toy weights, the guarantee's method for each is pinned
  to the weights at the instance they record, and a regime calibration is refused;
- against Postgres, on the world of ``tests/test_reranker_over_sources_end_to_end.py``,
  the guarantee completes the trees' set and a mixture's set on the selection window,
  each with its stored scores divided by a thousand so that every best term falls under
  its cell's threshold and none is covered. Each delivered set is pinned to its arm's
  weights, records the set it completed by its sealed identity and is read at exactly the
  thresholds that arm's fit declared; every flagged row is raised to the smallest
  four-decimal value the evaluator counts at its own cell's threshold. It is compared with
  the set it completed by the guarantee's own comparison only, through the direct gate on
  exactly the fields that moved (the trees' information-accretion table among them for
  the trees' set), and the same request hands it back. The delivered set writes no
  explanations, the mixture's staying with the set it completed. A set is refused at a
  sub-source's thresholds, and at the thresholds of a fit it was not applied from.
"""

from __future__ import annotations

import hashlib
import io
import json
import tempfile
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core.calibration.guarantee import written_threshold
from protea.core.contracts.method import InstanceCut, Pin
from protea.core.explainers.stratum_mixture import NOT_AVAILABLE, explain_target
from protea.core.method_seal import CrossedMethodAxes, assert_gate, identity_digest
from protea.core.operating_point import (
    DECLARING_WEIGHT_KINDS,
    DeclaredThresholdUnreadable,
    ReadAt,
    load_declared_threshold_for,
)
from protea.core.operating_point.declared_for import APPLIED_PIN_ROLES
from protea.core.operating_point.window_fields import prediction_set_row
from protea.core.operations import _calibration_records as records
from protea.core.operations import apply_reranker_over_sources as apply_trees
from protea.core.operations._calibration_frame import CalibrationRefused, apply_side
from protea.core.operations._paired_panels_artifact import PanelComparabilityError
from protea.core.operations._paired_panels_choice import is_guaranteed, refuse_guaranteed_arms
from protea.core.operations._paired_panels_method import gate_sides
from protea.core.operations._paired_panels_payload import ComparePairedPanelsPayload
from protea.core.operations.apply_coverage_guarantee import (
    FINAL_KINDS,
    ApplyCoverageGuaranteeOperation,
    facts_of,
    guarantee_spec,
)
from protea.core.operations.apply_stratum_mixture import ApplyStratumMixtureOperation
from protea.core.operations.fit_stratum_mixture import FitStratumMixtureOperation
from protea.infrastructure.orm.models.method.method import Method
from tests.helpers.calibration_world import TARGETS, CalibrationWorld
from tests.helpers.cut_photos import make_job
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_reranker_over_sources_end_to_end import FOLD_SEED, trees, world  # noqa: F401

TREES = "reranker_over_sources"
MIXTURE = "stratum_mixture_weights"
ROUTER = "stratum_router_weights"
#: What a set applied from another set moves under the direct gate: its method and its inputs.
DIRECT_AXIS = ("input_identities", "method_id")


def test_the_final_kinds_are_the_fits_a_recipe_can_end_with() -> None:
    """Each final kind declares a threshold per cell, and its fitted method pins its weights
    under a role that ``APPLIED_PIN_ROLES`` names. The guarantee reads the completed set's
    threshold through that check, so a final kind without its role there would have every
    set refused. A sub-source's regime calibration is not a final arm."""
    assert FINAL_KINDS == ("calibrated_maximum", TREES, MIXTURE, ROUTER)
    assert "regime_calibration" not in FINAL_KINDS
    for kind in FINAL_KINDS:
        assert kind in DECLARING_WEIGHT_KINDS
        assert records.method_name_of_kind(kind) in APPLIED_PIN_ROLES


# ---------------------------------------------------------------------------
# Toy weights: the guarantee's method for each final kind
# ---------------------------------------------------------------------------

SNAPSHOT = uuid.UUID(int=7)


class _Toy:
    """One weights row and its bytes, as ``records.read_fit`` reads them."""

    def __init__(self, kind: str, document: dict[str, Any]) -> None:
        blob = json.dumps(document).encode()
        self.weights = SimpleNamespace(
            id=uuid.uuid4(),
            kind=kind,
            uri="toy/weights.json",
            sha256=hashlib.sha256(blob).hexdigest(),
        )
        self.store = {self.weights.uri: blob}

    def get(self, _model: object, key: uuid.UUID) -> SimpleNamespace | None:
        return self.weights if key == self.weights.id else None


@pytest.mark.parametrize("kind", [TREES, MIXTURE, ROUTER])
def test_the_guarantees_method_is_pinned_to_the_final_arms_weights(kind: str) -> None:
    instance = {"release": 211, "ontology_snapshot_id": str(SNAPSHOT)}
    document = {"kind": kind, "instance": instance, "declared_thresholds": {}}
    toy = _Toy(kind, document)
    weights = str(toy.weights.id)
    registered = records.read_fit(toy, toy.store, weights, FINAL_KINDS)  # type: ignore[arg-type]
    spec = guarantee_spec(registered.weights, registered.document)
    assert spec.code == f"coverage-guarantee-{records.content_digest(document)[:12]}"
    assert spec.instance == InstanceCut(211, SNAPSHOT)
    pin = Pin("declared-threshold", toy.weights.sha256, (f"model_weights:{weights}",))
    assert spec.pins == (pin,)
    with pytest.raises(CalibrationRefused, match="record no instance"):
        guarantee_spec(toy.weights, {"kind": kind})


def test_a_sub_sources_calibration_is_not_a_final_arm() -> None:
    toy = _Toy("regime_calibration", {"kind": "regime_calibration"})
    weights = str(toy.weights.id)
    with pytest.raises(CalibrationRefused, match="this step reads"):
        records.read_fit(toy, toy.store, weights, FINAL_KINDS)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Postgres: the trees' set and a mixture's set completed on the selection window
# ---------------------------------------------------------------------------


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def _run(pg: Session, operation: Any, payload: dict[str, Any]) -> dict[str, Any]:  # noqa: F811
    """One operation run from its payload with its job, as a worker runs it, committed."""
    job = str(make_job(pg, operation.name))
    result = operation.execute(pg, {**payload, "_job_id": job}, emit=_quiet).result
    pg.commit()
    return result


def _guarantee(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    completed: str,
    weights: str,
    reserve: str,
) -> dict[str, Any]:
    return _run(
        pg,
        ApplyCoverageGuaranteeOperation(),
        {
            "prediction_set_id": completed,
            "evaluation_set_id": str(world.selection.id),
            "declared_threshold_id": weights,
            "reserve_prediction_set_id": reserve,
            "rule": "raise_best_unknown_term_to_declared_threshold",
        },
    )


def _scores(pg: Session, set_id: str) -> dict[tuple[str, str], float]:  # noqa: F811
    found = pg.execute(
        text(
            "SELECT s.protein_accession, t.go_id, u.score FROM prediction_score s "
            "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
            "JOIN go_term t ON t.id = u.go_term_id WHERE s.prediction_set_id = :s"
        ),
        {"s": set_id},
    )
    return {(protein, term): float(score) for protein, term, score in found}


def _lowered(pg: Session, set_id: str) -> str:  # noqa: F811
    """A set's stored scores divided by a thousand, in place, so its best terms fall under the
    thresholds and the guarantee raises them; the set is still the one its arm applied."""
    lowered = pg.execute(
        text(
            "UPDATE prediction_score SET scores = ARRAY(SELECT u.score / 1000 FROM "
            "unnest(scores) WITH ORDINALITY AS u(score, n) ORDER BY u.n) "
            "WHERE prediction_set_id = CAST(:s AS uuid)"
        ),
        {"s": set_id},
    )
    assert lowered.rowcount > 0  # type: ignore[attr-defined]
    pg.commit()
    return set_id


def _reserve(pg: Session, trees: dict[str, Any]) -> str:  # noqa: F811
    """The term frequency set on the selection window: the raw set its calibrated set read."""
    row = prediction_set_row(pg, trees["calibrated"]["term-frequency"])
    assert row is not None
    return str(row["meta"]["input_sets"]["term-frequency"])


def _explanations(pg: Session, set_id: str) -> int:  # noqa: F811
    found = pg.execute(
        text(
            "SELECT count(*) FROM prediction_explanation WHERE prediction_set_id = CAST(:s AS uuid)"
        ),
        {"s": set_id},
    )
    return int(found.scalar_one())


def _stored_accessions(pg: Session, set_id: str) -> list[str]:  # noqa: F811
    found = pg.execute(
        text(
            "SELECT protein_accession FROM prediction_score "
            "WHERE prediction_set_id = CAST(:s AS uuid) ORDER BY protein_accession"
        ),
        {"s": set_id},
    )
    return [str(a) for a in found.scalars()]


def _cost(rung: str, **declared: Any) -> ComparePairedPanelsPayload:
    return ComparePairedPanelsPayload.model_validate(
        {
            "evaluation_result_id": str(uuid.uuid4()),
            "baseline_evaluation_result_id": str(uuid.uuid4()),
            "ladder_declaration": {"rung": rung, "role": "coverage_guarantee_cost", **declared},
        }
    )


def _delivered_at_the_arms_thresholds(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    delivered: dict[str, Any],
    completed: str,
    weights: str,
    kind: str,
) -> dict[str, Any]:
    """What every delivered set holds, read for the arm whose weights it was completed at."""
    assert delivered["pairs"] == 3 * len(TARGETS)
    tallies = ("covered", "forced", "reserve", "uncovered", "without_a_threshold")
    assert sum(delivered[k] for k in tallies) == delivered["pairs"]
    # The completed set's scores were lowered under every threshold, so no pair whose cell
    # declares one was covered and the guarantee raised them.
    assert delivered["covered"] == 0 and delivered["forced"] > 0
    row = prediction_set_row(pg, delivered["prediction_set_id"])
    completed_row = prediction_set_row(pg, completed)
    assert row is not None and completed_row is not None
    assert row["meta"]["input_sets"]["prediction_set"] == completed
    assert row["meta"]["input_identities"]["prediction_set"] == identity_digest(completed_row)
    registered = records.read_fit(pg, world.store, weights, (kind,))
    method = pg.get(Method, row["method_id"])
    assert method is not None and method.code.startswith("coverage-guarantee-")
    assert [(pin.role, pin.sha256) for pin in method.pins] == [
        ("declared-threshold", registered.weights.sha256)
    ]
    assert is_guaranteed(pg, row)
    # Read by the path every reading takes, at exactly the thresholds the arm's fit declared.
    at = ReadAt(row, str(world.selection.id))
    read = load_declared_threshold_for(pg, weights, world.store, at)
    block = registered.document["declared_thresholds"]
    assert block and read.taus == {cell: float(entry["tau"]) for cell, entry in block.items()}
    # Every flagged row sits at the smallest four-decimal value counted at its own cell's
    # threshold, its cell read from the window's t0 side as the guarantee reads it.
    evidence = row["meta"]["evidence_artifact"]
    flags = pq.read_table(
        io.BytesIO(Path(str(evidence["uri"]).removeprefix("file://")).read_bytes())
    )
    assert flags.num_rows == delivered["forced"] + delivered["reserve"]
    with tempfile.TemporaryDirectory() as tmp:
        side, _ = apply_side(pg, str(world.selection.id), Path(tmp))
        facts = facts_of(side, dict(read.taus))
    scores = _scores(pg, delivered["prediction_set_id"])
    flagged = zip(flags["accession"].to_pylist(), flags["go_id"].to_pylist(), strict=True)
    for protein, term in flagged:
        cell = facts.cell_of[(protein, facts.aspect_of[term])]
        assert abs(scores[(protein, term)] - written_threshold(read.taus[cell])) < 1e-6
    return row


@pytest.mark.integration
def test_the_guarantee_completes_the_trees_set_at_the_thresholds_their_fit_declared(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    trees: dict[str, Any],  # noqa: F811
) -> None:
    fitted = trees["fitted"]
    selection = str(world.selection.id)
    applied = _run(
        pg,
        apply_trees.ApplyRerankerOverSourcesOperation(),
        {
            "calibration_weights_id": fitted["weights_id"],
            "evaluation_set_id": selection,
            "inputs": trees["calibrated"],
            "information_accretion_set_id": world.accretion[selection],
        },
    )
    completed, reserve = _lowered(pg, applied["prediction_set_id"]), _reserve(pg, trees)
    delivered = _guarantee(pg, world, completed, fitted["weights_id"], reserve)
    row = _delivered_at_the_arms_thresholds(
        pg, world, delivered, completed, fitted["weights_id"], TREES
    )
    again = _guarantee(pg, world, completed, fitted["weights_id"], reserve)
    assert again["prediction_set_id"] == delivered["prediction_set_id"] and again["skipped"]

    # The guarantee's cost compares the delivered set with the set it completed, and only so,
    # through the direct gate on what moved: the method, the inputs and the trees' table,
    # which the trees' set records and the delivered set holds only inside its input's
    # identity. The axis of the set's method and inputs alone is refused.
    trees_row = prediction_set_row(pg, completed)
    assert trees_row is not None
    cost = _cost(TREES, stack_version=2)
    refuse_guaranteed_arms(pg, cost, (row, trees_row))
    with pytest.raises(PanelComparabilityError, match="the set it completed"):
        refuse_guaranteed_arms(pg, cost, (trees_row, row))
    sides = gate_sides(pg, "direct", row, trees_row)
    axis = ("information_accretion_set", *DIRECT_AXIS)
    assert assert_gate("direct", axis, *sides) == axis
    with pytest.raises(CrossedMethodAxes, match="information_accretion_set"):
        assert_gate("direct", DIRECT_AXIS, *sides)

    # A sub-source's thresholds do not complete the trees' set, nor the trees' a sub-source's.
    calibration = trees["calibrated"]["homology-truth"]
    document = records.read_fit(pg, world.store, fitted["weights_id"], (TREES,)).document
    (calibration_weights,) = {e["out_of_fold_weights_id"] for e in document["recipe"]["stack"]}
    with pytest.raises(CalibrationRefused, match="of kind 'regime_calibration'; this step reads"):
        _guarantee(pg, world, completed, calibration_weights, reserve)
    pg.rollback()
    with pytest.raises(DeclaredThresholdUnreadable, match="was not applied from weights"):
        _guarantee(pg, world, calibration, fitted["weights_id"], reserve)
    pg.rollback()


@pytest.mark.integration
def test_the_guarantee_completes_a_mixtures_set_at_the_thresholds_its_fit_declared(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    trees: dict[str, Any],  # noqa: F811
) -> None:
    # A mixture of the two sub-sources of the calibration the trees' export read.
    document = records.read_fit(pg, world.store, trees["fitted"]["weights_id"], (TREES,)).document
    (calibration,) = {entry["out_of_fold_weights_id"] for entry in document["recipe"]["stack"]}
    labels = sorted(trees["calibrated"])
    mixture = _run(
        pg,
        FitStratumMixtureOperation(),
        {
            "name": "toy-stratum-mixture-guaranteed",
            "fitting_windows": world.fit_window_ids(),
            "members": [
                {"label": label, "out_of_fold_weights_id": calibration, "label_in_weights": label}
                for label in labels
            ],
            "weighting": "simplex",
            "folds": {"count": 5, "seed": FOLD_SEED},
            "information_accretion_set_ids": world.fit_accretion(),
        },
    )
    mixed = _run(
        pg,
        ApplyStratumMixtureOperation(),
        {
            "calibration_weights_id": mixture["weights_id"],
            "evaluation_set_id": str(world.selection.id),
            "inputs": trees["calibrated"],
        },
    )
    completed, reserve = _lowered(pg, mixed["prediction_set_id"]), _reserve(pg, trees)
    delivered = _guarantee(pg, world, completed, mixture["weights_id"], reserve)
    row = _delivered_at_the_arms_thresholds(
        pg, world, delivered, completed, mixture["weights_id"], MIXTURE
    )
    # Neither set writes explanation rows. The mixture's are recomputed on request only
    # while its stored scores are the ones it wrote; _lowered rescaled them in place, so
    # the recomputation refuses them, and the delivered set holds none.
    assert _explanations(pg, completed) == 0
    assert _explanations(pg, delivered["prediction_set_id"]) == 0
    target = next(iter(_stored_accessions(pg, completed)))
    found = explain_target(pg, completed, target, store=world.store)
    assert found.status == (
        f"{NOT_AVAILABLE}: the evidence's scores differ from the stored ones"
    ), found.status
    assert found.rows and all(r.explanation is None for r in found.rows)
    # The cost comparison moves the method and the inputs only, the mixture's table digest
    # being execution.
    mixture_row = prediction_set_row(pg, completed)
    assert mixture_row is not None
    cost = _cost("stratum_mixture")
    refuse_guaranteed_arms(pg, cost, (row, mixture_row))
    with pytest.raises(PanelComparabilityError, match="the set it completed"):
        refuse_guaranteed_arms(pg, cost, (mixture_row, row))
    sides = gate_sides(pg, "direct", row, mixture_row)
    assert assert_gate("direct", DIRECT_AXIS, *sides) == DIRECT_AXIS
    # A member's set is not the mixture's, so the mixture's thresholds do not complete it.
    with pytest.raises(DeclaredThresholdUnreadable, match="was not applied from weights"):
        _guarantee(pg, world, trees["calibrated"][labels[0]], mixture["weights_id"], reserve)
    pg.rollback()
