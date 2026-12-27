"""The router's apply and its explanation, on the calibration world.

On the world of ``tests/helpers/calibration_world.py``, over the two members the mixture's own
tests fit (a homology vote and term frequency, each read through a regime calibration with the
cell as its only key), the router:

- is fitted on the fitting windows and applied to the selection window, where it writes one
  compact set and no explanation row, with the booster it read recorded in the set's
  ``input_artifacts`` and the facts behind every row in the evidence parquet its
  ``evidence_artifact`` names; applied again it hands back the same set;
- explains every row on request (:mod:`protea.core.explainers.stratum_router`) from that parquet
  and the pinned booster: the vector the row was answered from, the shape of that vector, the
  score the booster gave it, what the same booster gives the row with each member muted and the
  member whose muting lowers it most; and it answers ``not available``, with the stored scores,
  under other router code;
- answers a window with no placement, which the mixture's apply refuses for want of one, since
  the router reads no stratum and so no identity or length band.

The shape of the boosters is lowered from the shipped default: the toy world holds about a
hundred fitting rows, so 200 rows per leaf would make every tree a single leaf and the test
would assert nothing about routing.
"""

from __future__ import annotations

import hashlib
import io
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import explainers
from protea.core.explainers import shared
from protea.core.explainers import stratum_router as explainer
from protea.core.method_seal import method_identity
from protea.core.operating_point.declared_for import applied_weights
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations.apply_stratum_mixture import ApplyStratumMixtureOperation
from protea.core.operations.apply_stratum_router import (
    EVIDENCE_TYPES,
    ApplyStratumRouterOperation,
    booster_entry,
    fitted_members,
)
from protea.core.operations.fit_stratum_router import KIND, FitStratumRouterOperation
from protea.core.stratum_router import SHAPE_COLUMNS, column_names
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.method.method import Method
from tests.helpers.calibration_world import SEED, CalibrationWorld
from tests.helpers.cut_photos import make_job
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_stratum_mixture_operations import (  # noqa: F401
    MEMBERS,
    _calibrated,
    _mixture,
    _quiet,
    _raw,
    _reading,
    world,
)

#: The boosters the toy world can carry: eight small trees over its hundred or so fitting rows,
#: with both fractions at 1.0 so bagging is out of the determinism question.
SHAPE = {
    "rounds": 8,
    "learning_rate": 0.2,
    "leaves": 4,
    "minimum_rows_per_leaf": 1,
    "feature_fraction": 1.0,
    "bagging_fraction": 1.0,
    "seed": 7,
}


def _router(pg: Session, world: CalibrationWorld, readings: dict[str, str]) -> dict[str, Any]:  # noqa: F811
    """The router over ``readings`` (member to calibration), fitted on the fitting windows."""
    payload = {
        "name": "toy-stratum-router",
        "fitting_windows": world.fit_window_ids(),
        "members": [
            {"label": label, "out_of_fold_weights_id": weights, "label_in_weights": label}
            for label, weights in readings.items()
        ],
        "shape": SHAPE,
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
        "_job_id": str(make_job(pg, "fit_stratum_router")),
    }
    result = FitStratumRouterOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return result


def _apply(pg: Session, window: Any, weights: str, inputs: dict[str, str]) -> dict[str, Any]:  # noqa: F811
    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(window.id),
        "inputs": inputs,
        "_job_id": str(make_job(pg, "apply_stratum_router")),
    }
    result = ApplyStratumRouterOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return result


def _inputs(pg: Session, world: CalibrationWorld, readings: dict[str, str]) -> dict[str, str]:  # noqa: F811
    """Each member's calibrated set on the selection window, which is what an apply reads."""
    raw = _raw(pg, world)
    return {
        label: _calibrated(
            pg, world.selection, readings[label], label, raw[label][str(world.selection.id)]
        )
        for label in MEMBERS
    }


def _facts(pset: PredictionSet) -> Any:
    """The set's evidence parquet, read back from the store and checked against its sha256."""
    evidence = pset.meta["evidence_artifact"]
    blob = Path(str(evidence["uri"]).removeprefix("file://")).read_bytes()
    assert hashlib.sha256(blob).hexdigest() == evidence["sha256"]
    return pq.read_table(io.BytesIO(blob))


def _explanation_rows(pg: Session, set_id: Any) -> int:  # noqa: F811
    found = pg.execute(
        text("SELECT count(*) FROM prediction_explanation WHERE prediction_set_id = :s"),
        {"s": set_id},
    )
    return int(found.scalar_one())


@pytest.mark.integration
def test_the_router_is_applied_per_row_and_every_row_explained(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
) -> None:
    readings = {label: _reading(pg, world, _raw(pg, world)[label], label) for label in MEMBERS}
    fitted = _router(pg, world, readings)
    registered = records.read_fit(pg, world.store, fitted["weights_id"], (KIND,))
    document = registered.document
    assert fitted_members(document) == MEMBERS
    assert booster_entry(document)["sha256"] == document["boosters"]["full"]["sha256"]

    method = pg.get(Method, fitted["method_id"])
    assert method is not None and method.code.startswith("stratum-router-")
    assert method.explains and method.family == "embedding-reranker"
    assert sorted(pin.role for pin in method.pins) == [
        "calibration-input",
        "calibration-input",
        "stratum-router",
    ]

    inputs = _inputs(pg, world, readings)
    applied = _apply(pg, world.selection, fitted["weights_id"], inputs)
    assert applied["rows"] > 0 and applied["rows_routed"] > 0
    assert sum(applied["rows_by_leading_member"].values()) == applied["rows"]
    assert set(applied["rows_by_leading_member"]) <= {*MEMBERS, "no_leading_member"}

    pset = pg.get(PredictionSet, applied["prediction_set_id"])
    assert pset is not None and pset.method_id == method.id
    assert pset.meta["input_sets"] == dict(sorted(inputs.items()))
    read = explainer.recorded_booster(pset.meta)
    assert read["sha256"] == document["boosters"]["full"]["sha256"]
    assert read["uri"] == document["boosters"]["full"]["uri"]
    # The seal classifies every key the apply writes, so a comparison can read the router.
    method_identity({c.name: getattr(pset, c.key) for c in PredictionSet.__table__.columns})
    assert fitted["weights_id"] in applied_weights(pg, method.id)

    facts = _facts(pset)
    assert facts.column_names == list(EVIDENCE_TYPES)
    assert facts.num_rows == applied["rows"] == applied["evidence_artifact"]["rows"]
    held = facts.schema.metadata
    assert held[b"members"].decode() == ",".join(MEMBERS)
    assert held[explainer.ROUTER_CODE_KEY].decode() == explainer.ROUTER_CODE_SHA256
    assert held[explainer.BOOSTER_KEY].decode() == read["sha256"]
    assert held[explainer.LIGHTGBM_KEY]
    assert _explanation_rows(pg, pset.id) == 0

    shared.clear_cache()
    accession = str(facts.column("accession")[0])
    found = explainer.explain_target(pg, pset.id, accession, store=world.store)
    assert found.status == explainer.COMPUTED, found.status
    assert found.rows
    assert found.explained_by["inputs"]["booster"] == read["sha256"]
    assert found.explained_by["router_code"] == explainer.ROUTER_CODE_SHA256
    scores = [row.score for row in found.rows]
    assert scores == sorted(scores, reverse=True)
    for row in found.rows:
        said = row.explanation
        assert set(said) == {
            "member_probabilities",
            "vector_shape",
            "leading_member",
            "routed_score",
            "muted",
            "answered_from",
            "booster",
        }
        assert "weights" not in said and "level" not in said
        assert said["leading_member"] in (*MEMBERS, None)
        assert said["answered_from"] in (*MEMBERS, None)
        assert said["booster"]["sha256"] == read["sha256"]
        if said["member_probabilities"] is not None:
            assert list(said["member_probabilities"]) == list(MEMBERS)
            assert list(said["vector_shape"]) == list(SHAPE_COLUMNS)
            assert list(said["muted"]) == list(MEMBERS)
    # One term of the same target, and a protein the set never read.
    one = explainer.explain_target(pg, pset.id, accession, found.rows[0].go_id, store=world.store)
    assert [r.go_id for r in one.rows] == [found.rows[0].go_id]
    absent = explainer.explain_target(pg, pset.id, "P00000", store=world.store)
    assert absent.status.startswith(explainer.NOT_AVAILABLE) and absent.rows == ()

    # The registry picks this explainer for the set, so the kind no longer says it explains
    # and then answers that no explainer exists.
    asked = explainers.Asked(store=world.store)
    rows = [(row.go_id, row.aspect, row.score) for row in found.rows]
    through = explainers.explain(pg, pset, accession, rows, asked=asked)
    assert through.status == explainer.COMPUTED
    assert through.explained_by["explainer"] == "stratum_router"
    assert [r.explanation for r in through.rows] == [r.explanation for r in found.rows]

    again = _apply(pg, world.selection, fitted["weights_id"], inputs)
    assert again["prediction_set_id"] == applied["prediction_set_id"]


@pytest.mark.integration
def test_an_explanation_is_not_available_under_other_router_code(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The routed score is checked, but the leading member and the muting are rules of the code."""
    readings = {label: _reading(pg, world, _raw(pg, world)[label], label) for label in MEMBERS}
    fitted = _router(pg, world, readings)
    applied = _apply(pg, world.selection, fitted["weights_id"], _inputs(pg, world, readings))
    pset = pg.get(PredictionSet, applied["prediction_set_id"])
    assert pset is not None
    accession = str(_facts(pset).column("accession")[0])

    shared.clear_cache()
    monkeypatch.setattr(explainer, "ROUTER_CODE_SHA256", "0" * 64)
    found = explainer.explain_target(pg, pset.id, accession, store=world.store)
    assert found.status.startswith(explainer.NOT_AVAILABLE)
    assert "router code" in found.status
    # The stored scores are served alone, which is what an explanation may never invent.
    assert found.rows and all(row.explanation is None for row in found.rows)
    assert [row.score for row in found.rows] == sorted(
        (row.score for row in found.rows), reverse=True
    )


@pytest.mark.integration
def test_a_window_with_no_placement_carries_a_routers_set_and_no_mixtures(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
) -> None:
    """The router reads no identity or length band, so the two are not comparable there."""
    readings = {label: _reading(pg, world, _raw(pg, world)[label], label) for label in MEMBERS}
    router = _router(pg, world, readings)
    mixture = _mixture(pg, world, readings)
    inputs = _inputs(pg, world, readings)
    pg.execute(
        text("DELETE FROM window_placement WHERE evaluation_set_id = :w"),
        {"w": str(world.selection.id)},
    )
    pg.commit()

    applied = _apply(pg, world.selection, router["weights_id"], inputs)
    assert applied["rows"] > 0

    with pytest.raises(CalibrationRefused, match="no placement"):
        ApplyStratumMixtureOperation().execute(
            pg,
            {
                "calibration_weights_id": mixture["weights_id"],
                "evaluation_set_id": str(world.selection.id),
                "inputs": inputs,
                "_job_id": str(make_job(pg, "apply_stratum_mixture")),
            },
            emit=_quiet,
        )


def test_the_apply_refuses_weights_that_name_no_booster_over_every_row() -> None:
    """A per-fold booster is never applied: a window the fit never saw has no fold."""
    with pytest.raises(CalibrationRefused, match="no booster over every fitting row"):
        booster_entry({"name": "toy", "boosters": {"folds": [{"fold": 0}]}})
    document = {
        "record": {"members": ["a", "b"]},
        "recipe": {"members": {"a": {}, "b": {}}, "columns": list(column_names(("a", "b")))},
    }
    assert fitted_members(document) == ("a", "b")
    document["recipe"]["members"] = {"a": {}, "c": {}}
    with pytest.raises(CalibrationRefused, match="its recipe names"):
        fitted_members(document)
