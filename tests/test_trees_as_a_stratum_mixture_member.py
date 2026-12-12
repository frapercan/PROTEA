"""The trees over the sources as a member of the stratum mixture.

The mixture (rung 13) reads each member through its out-of-fold artifact, and the trees
(rung 11a) keep theirs as a calibration does: their scores mapped per cell by maps
fitted out of fold, restored under each window's ancestry, under one label, their kind.
A member's weights are read among ``MEMBER_KINDS``, the lower levels' kinds and the
trees'. Here:

- on toy weights, a member of the trees passes the checks every member passes (the
  mixture's fitting windows, its fold assignment by seed, count and digest, a label its
  artifact holds) and is refused where any member is; the lower levels a calibration, a
  maximum or a stack reads still leave the trees out;
- against Postgres, on the world of ``tests/test_reranker_over_sources_end_to_end.py``,
  the trees fitted there are mixed with a sub-source of the calibration their export
  read. The fit pins the trees' weights as an input and names their method and the fold
  assignment in the table's header; the apply reads the trees' set on the selection
  window as a member, records it by its sealed identity (the information-accretion table
  the trees weighted their columns by among it) and refuses a set not applied from the
  trees' weights in its place; and a fit under another fold assignment refuses the trees.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core.calibration.artifacts import artifact_bytes, out_of_fold_table
from protea.core.calibration.folds import FoldAssignment, FoldsDiffer
from protea.core.explainers.stratum_mixture import COMPUTED, explain_target
from protea.core.method_seal import identity_digest, method_identity
from protea.core.operating_point.window_fields import prediction_set_row
from protea.core.operations import _calibration_records as records
from protea.core.operations import apply_reranker_over_sources as apply_trees
from protea.core.operations import fit_reranker_over_sources as fit_trees
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import FitStratumMixturePayload
from protea.core.operations.apply_stratum_mixture import ApplyStratumMixtureOperation
from protea.core.operations.fit_regime_calibration import LOWER_KINDS
from protea.core.operations.fit_stratum_mixture import KIND as MIXTURE_KIND
from protea.core.operations.fit_stratum_mixture import (
    MEMBER_KINDS,
    FitStratumMixtureOperation,
    member_levels,
    table_key,
)
from protea.core.stratum_mixture import MixtureTable
from protea.core.stratum_mixture.table import read_parquet_header
from protea.infrastructure.orm.models.method.method import Method
from tests.helpers.calibration_world import SEED, CalibrationWorld
from tests.helpers.cut_photos import make_job
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_reranker_over_sources_end_to_end import FOLD_SEED, trees, world  # noqa: F401

#: The trees' weights kind, which is also the one label their out-of-fold artifact holds.
TREES = fit_trees.KIND


def test_the_trees_are_a_member_kind_and_not_a_lower_level() -> None:
    """A member may be any lower level or the trees. The lower levels stay as they were, so a
    calibration, a maximum or a stack still refuses the trees' weights."""
    assert TREES == "reranker_over_sources"
    assert MEMBER_KINDS == (*LOWER_KINDS, TREES)
    assert TREES not in LOWER_KINDS
    assert MIXTURE_KIND not in MEMBER_KINDS


# ---------------------------------------------------------------------------
# Toy weights: the checks every member passes, read on a member of the trees
# ---------------------------------------------------------------------------

#: The toy mixture's fitting windows.
WINDOWS = sorted(str(uuid.UUID(int=n)) for n in (1, 2))


def _sha256(blob: bytes) -> str:
    return hashlib.sha256(blob).hexdigest()


def _folds(digest: str = "a" * 64) -> FoldAssignment:
    """A toy fold assignment; only its seed, count and digest are checked."""
    return FoldAssignment(
        seed="toy-folds",
        count=5,
        photo_ids=("toy-photo",),
        folds={"P1": 0, "P2": 3},
        groups=2,
        largest_group=1,
        digest=digest,
    )


@dataclass
class _Toy:
    """Weights rows and the bytes they name, read as ``records.read_fit`` reads them: the
    session's ``get`` returns a row, and the store's ``get`` the bytes under a uri."""

    rows: dict[uuid.UUID, SimpleNamespace] = field(default_factory=dict)
    store: dict[str, bytes] = field(default_factory=dict)

    def get(self, _model: object, key: uuid.UUID) -> SimpleNamespace | None:
        return self.rows.get(key)

    def fit(self, kind: str, labels: tuple[str, ...], **changes: Any) -> str:
        """A fit of ``kind`` whose artifact holds one row per label and window."""
        weights_id = uuid.uuid4()
        artifact = artifact_bytes(
            [
                out_of_fold_table(
                    window,
                    label,
                    (["P1"], ["BPO"], ["GO:0000001"], np.array([0.5]), np.array([0])),
                )
                for label in labels
                for window in WINDOWS
            ]
        )
        self.store[f"toy/{weights_id}/out-of-fold.parquet"] = artifact
        document: dict[str, Any] = {
            "kind": kind,
            "fitting_windows": WINDOWS,
            "fold_assignment": _folds().record(),
            "out_of_fold_artifact": {
                "uri": f"toy/{weights_id}/out-of-fold.parquet",
                "sha256": _sha256(artifact),
            },
            **changes,
        }
        if kind == "regime_calibration":
            document["sources"] = {label: {} for label in labels}
        blob = json.dumps(document).encode()
        self.store[f"toy/{weights_id}/weights.json"] = blob
        self.rows[weights_id] = SimpleNamespace(
            id=weights_id, kind=kind, uri=f"toy/{weights_id}/weights.json", sha256=_sha256(blob)
        )
        return str(weights_id)


def _payload(members: dict[str, tuple[str, str]]) -> FitStratumMixturePayload:
    return FitStratumMixturePayload.model_validate(
        {
            "name": "toy-stratum-mixture",
            "fitting_windows": WINDOWS,
            "members": [
                {"label": label, "out_of_fold_weights_id": weights, "label_in_weights": inner}
                for label, (weights, inner) in members.items()
            ],
            "folds": {"count": 5, "seed": "toy-folds"},
            "information_accretion_set_ids": {
                w: str(uuid.UUID(int=10 + i)) for i, w in enumerate(WINDOWS)
            },
        }
    )


def test_a_member_of_the_trees_is_read_through_its_out_of_fold_artifact() -> None:
    toy = _Toy()
    trees_weights = toy.fit(TREES, (TREES,))
    calibration = toy.fit("regime_calibration", ("homology-truth",))
    members = {"trees": (trees_weights, TREES), "homology-truth": (calibration, "homology-truth")}
    instance = SimpleNamespace(folds=_folds())
    found = member_levels(toy, toy.store, _payload(members), instance)  # type: ignore[arg-type]
    assert sorted(found) == ["homology-truth", "trees"]
    assert found["trees"].registered.weights.kind == TREES
    assert found["trees"].artifact.sources() == [TREES]
    assert found["trees"].artifact.rows(TREES, WINDOWS[0]).num_rows == 1
    # The read the mixture made before, among the lower levels' kinds, refused the trees.
    with pytest.raises(CalibrationRefused, match="this step reads"):
        records.read_fit(toy, toy.store, trees_weights, LOWER_KINDS)  # type: ignore[arg-type]
    # A mixture is not a member of a mixture.
    mixture = toy.fit(MIXTURE_KIND, (MIXTURE_KIND,))
    with pytest.raises(CalibrationRefused, match="this step reads"):
        records.read_fit(toy, toy.store, mixture, MEMBER_KINDS)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("changes", "label", "refusal", "message"),
    [
        (
            {"fold_assignment": _folds("b" * 64).record()},
            TREES,
            FoldsDiffer,
            "was fitted under another fold assignment",
        ),
        (
            {"fold_assignment": {**_folds().record(), "seed": "other-folds"}},
            TREES,
            FoldsDiffer,
            "was fitted under another fold assignment",
        ),
        ({"fitting_windows": WINDOWS[:1]}, TREES, CalibrationRefused, "was fitted on windows"),
        ({}, "trees", CalibrationRefused, "holds no source 'trees'"),
    ],
    ids=["another fold digest", "another fold seed", "other fitting windows", "another label"],
)
def test_a_member_of_the_trees_is_refused_where_any_member_is(
    changes: dict[str, Any], label: str, refusal: type[Exception], message: str
) -> None:
    toy = _Toy()
    trees_weights = toy.fit(TREES, (TREES,), **changes)
    calibration = toy.fit("regime_calibration", ("homology-truth",))
    members = {"trees": (trees_weights, label), "homology-truth": (calibration, "homology-truth")}
    instance = SimpleNamespace(folds=_folds())
    with pytest.raises(refusal, match=f"weights {trees_weights} {message}"):
        member_levels(toy, toy.store, _payload(members), instance)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Postgres: the trees fitted on the export, mixed, applied and refused
# ---------------------------------------------------------------------------


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def _run(pg: Session, operation: Any, payload: dict[str, Any]) -> dict[str, Any]:  # noqa: F811
    """One operation run from its payload with its job, as a worker runs it, committed."""
    job = str(make_job(pg, operation.name))
    result = operation.execute(pg, {**payload, "_job_id": job}, emit=_quiet).result
    pg.commit()
    return result


def _mixture_payload(
    world: CalibrationWorld,  # noqa: F811
    members: dict[str, tuple[str, str]],
    seed: str = FOLD_SEED,
) -> dict[str, Any]:
    return {
        "name": "toy-stratum-mixture-with-the-trees",
        "fitting_windows": world.fit_window_ids(),
        "members": [
            {"label": label, "out_of_fold_weights_id": weights, "label_in_weights": inner}
            for label, (weights, inner) in members.items()
        ],
        "weighting": "simplex",
        "folds": {"count": 5, "seed": seed},
        "information_accretion_set_ids": world.fit_accretion(),
    }


@pytest.mark.integration
def test_the_trees_are_mixed_with_a_sub_source_and_their_set_is_read_as_a_member(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    trees: dict[str, Any],  # noqa: F811
) -> None:
    fitted = trees["fitted"]
    document = records.read_fit(pg, world.store, fitted["weights_id"], (TREES,)).document
    # The calibration the trees' export read its two sub-sources from.
    (calibration,) = {entry["out_of_fold_weights_id"] for entry in document["recipe"]["stack"]}
    (calibration_sha,) = {entry["sha256"] for entry in document["read_weights"]}
    members = {
        "trees": (fitted["weights_id"], TREES),
        "homology-truth": (calibration, "homology-truth"),
    }
    mixture = _run(pg, FitStratumMixtureOperation(), _mixture_payload(world, members))

    registered = records.read_fit(pg, world.store, mixture["weights_id"], (MIXTURE_KIND,))
    recipe = registered.document["recipe"]
    assert recipe["members"]["trees"] == {
        "out_of_fold_weights_id": fitted["weights_id"],
        "label_in_weights": TREES,
    }
    assert recipe["folds"]["digest"] == document["fold_assignment"]["digest"]
    table = MixtureTable.from_document(registered.document["table"])
    assert table.members == ("homology-truth", "trees")
    method = pg.get(Method, uuid.UUID(mixture["method_id"]))
    assert method is not None
    inputs = sorted(pin.sha256 for pin in method.pins if pin.role == "calibration-input")
    assert inputs == sorted([fitted["sha256"], calibration_sha])
    header = read_parquet_header(world.store.get(table_key(table.sha256)))
    assert header["members"]["trees"]["method_id"] == fitted["method_id"]
    assert header["fold_assignment_digest"] == document["fold_assignment"]["digest"]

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
    sets = {
        "trees": applied["prediction_set_id"],
        "homology-truth": trees["calibrated"]["homology-truth"],
    }
    apply = {"calibration_weights_id": mixture["weights_id"], "evaluation_set_id": selection}
    mixed = _run(pg, ApplyStratumMixtureOperation(), {**apply, "inputs": sets})
    assert mixed["rows"] > 0 and mixed["evidence_artifact"]["rows"] == mixed["rows"]
    row = prediction_set_row(pg, mixed["prediction_set_id"])
    assert row is not None and str(row["method_id"]) == mixture["method_id"]
    assert row["meta"]["input_sets"] == dict(sorted(sets.items()))
    # The mixture's set records the trees' set by its sealed identity, which names the
    # information-accretion table the trees weighted their columns by; the seal reads it.
    homology_row = prediction_set_row(pg, sets["homology-truth"])
    trees_row = prediction_set_row(pg, sets["trees"])
    assert homology_row is not None and trees_row is not None
    weighted_by = method_identity(trees_row)["information_accretion_set"]
    assert str(weighted_by["id"]) == str(world.accretion[selection])
    assert row["meta"]["input_identities"] == {
        "homology-truth": identity_digest(homology_row),
        "trees": identity_digest(trees_row),
    }
    assert method_identity(row)["input_identities"] == row["meta"]["input_identities"]
    # No explanation row is written; each row's is recomputed on request, weighing both members.
    stored = pg.execute(
        text("SELECT count(*) FROM prediction_explanation WHERE prediction_set_id = :s"),
        {"s": mixed["prediction_set_id"]},
    )
    assert stored.scalar_one() == 0
    accessions = pg.execute(
        text("SELECT protein_accession FROM prediction_score WHERE prediction_set_id = :s"),
        {"s": mixed["prediction_set_id"]},
    ).scalars()
    explained = [
        explain_target(pg, mixed["prediction_set_id"], str(a), store=world.store)
        for a in accessions
    ]
    assert {found.status for found in explained} == {COMPUTED}
    payloads = [r.explanation for found in explained for r in found.rows]
    assert len(payloads) == mixed["rows"]
    assert all(set(p["weights"]) == {"homology-truth", "trees"} for p in payloads)

    # A set not applied from the trees' weights is refused as the trees' member.
    swapped = {**sets, "trees": trees["calibrated"]["term-frequency"]}
    with pytest.raises(CalibrationRefused, match="was not applied from weights"):
        _run(pg, ApplyStratumMixtureOperation(), {**apply, "inputs": swapped})
    pg.rollback()
    # A mixture under another fold assignment refuses the trees, fitted under this one.
    with pytest.raises(
        FoldsDiffer, match=f"weights {fitted['weights_id']} was fitted under another fold"
    ):
        _run(pg, FitStratumMixtureOperation(), _mixture_payload(world, members, seed=SEED))
    pg.rollback()
