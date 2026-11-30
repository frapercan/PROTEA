"""An arm that scores every term 1, compared with a scored arm, read from the database.

The own annotations of the literature ladder score every term 1, so every term
they predict passes every threshold of cafaeval's grid and their per-protein
grid is flat: one operating point, written at every threshold. With
``--with-postgres`` two arms are scored by cafaeval for real on the tiny window
of :mod:`tests.helpers.operating_point`, one with the fixture's own scores and
one with the same terms at 1, their grids are written as the evaluator writes
them, and their results are stored with the cells the evaluation published.
``compare_paired_panels`` then reads both results from the database and their
grids from where they were written: re-selecting the threshold it compares them
and records the flat side, under either estimator, each against its own cell;
at a fixed threshold it refuses; a slice of the scored arm broadcast across the
grid at its own optimum, which the parity control lets through, is refused on
the threshold the evaluator recorded; and ``declare_operating_threshold`` still
declares no threshold for the flat arm.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.operating_point import grid
from protea.core.operations import _operating_point_reads as reads
from protea.core.operations import declare_operating_threshold as declare_module
from protea.core.operations._evaluate_prediction_set_driver import EvaluatorRunContext, _grid_frame
from protea.core.operations._evaluate_prediction_set_grid_artifact import (
    GRID_FILENAME,
    write_grid_parquet,
)
from protea.core.operations._evaluate_prediction_set_scale import annotate_maxima
from protea.core.operations._paired_panels_artifact import SETTINGS, ThresholdGridUnavailableError
from protea.core.operations.compare_paired_panels import ComparePairedPanelsOperation
from protea.core.operations.declare_operating_threshold import DeclareOperatingThresholdOperation
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.method.method import Method
from tests.helpers.operating_point import SCORES, write_frame
from tests.helpers.windows import make_window

pytest.importorskip("cafaeval")

#: The panels the fixture's window scores: two aspects in each category.
PANELS = ["NK:BPO", "NK:MFO", "LK:BPO", "LK:MFO", "PK:BPO", "PK:MFO"]


class _MemoryStore:
    """The artifact store, kept in memory: what was put, by key."""

    def __init__(self) -> None:
        self.blobs: dict[str, bytes] = {}

    def put(self, key: str, blob: bytes) -> str:
        self.blobs[key] = blob
        return key

    def get(self, key: str) -> bytes:
        return self.blobs[key]

    def exists(self, key: str) -> bool:
        return key in self.blobs


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


def _arm(pg: Session, window: EvaluationSet, code: str) -> PredictionSet:
    """A native method's set on the window; two arms differ in their method alone."""
    spec = MethodSpec(
        family=Family.EXPLAINABLE_UNITS,
        code=code,
        instance=InstanceCut(211, window.pivot_snapshot_id),
        recipe={"variant": "recipe"},
        pins=(Pin("photo", hashlib.sha256(b"211").hexdigest(), ()),),
        runtime="native",
        explains=True,
    )
    method = Method.from_spec(spec)
    pg.add(method)
    pg.flush()
    pset = PredictionSet(
        method_id=method.id,
        annotation_set_id=window.old_annotation_set_id,
        ontology_snapshot_id=window.pivot_snapshot_id,
        meta={
            "code_revision": "a" * 40,
            "dependency_revisions": {"protea-method": "69ea8af"},
            "query_population": {"count": 10, "sha256": "b" * 64},
            "evaluation_set_id": str(window.id),
            "algorithm": "native_method",
        },
    )
    pg.add(pset)
    pg.flush()
    return pset


def _evaluated(
    window: EvaluationSet, scores: list[float], frame: grid.EvaluatorInputs, root: Path
) -> dict[str, Any]:
    """The fixture's terms at ``scores``, scored by cafaeval; the grids written under root.

    Returns the per-setting cells the evaluation published, which is what a
    result row stores.
    """
    proteins, terms = zip(*((protein, term) for protein, term, _ in SCORES), strict=True)
    evaluation = grid.evaluate_to_grid(
        grid.score_table(proteins, terms, scores), frame, root / "work", ancestry=None
    )
    ctx = EvaluatorRunContext(
        artifacts_root=root,
        obo_path=frame.obo_path,
        nk_path=frame.ground_truth["NK"],
        lk_path=frame.ground_truth["LK"],
        pk_path=frame.ground_truth["PK"],
        pk_known_path=frame.pk_known_path,
        ia_path=frame.ia_path,
        toi_path=frame.toi_path,
        shared_pred_dir=str(root / "work" / "predictions"),
        ontology_snapshot_id=str(window.pivot_snapshot_id),
        evaluation_set_id=str(window.id),
        information_accretion_frame="33333333-3333-3333-3333-333333333333",
    )
    for setting in SETTINGS:
        artifact = evaluation.grids[setting]
        write_grid_parquet(
            root / "grids" / setting / GRID_FILENAME,
            artifact,
            _grid_frame(ctx, setting).stamp(artifact.variants),
        )
    # Each F variant's peak, as the evaluation driver records it beside the cells.
    for setting in SETTINGS:
        annotate_maxima(evaluation.settings[setting].curve, evaluation.settings[setting].metrics)
    return {setting: evaluation.settings[setting].metrics for setting in SETTINGS}


def _result(
    pg: Session, window: EvaluationSet, pset: PredictionSet, cells: dict[str, Any]
) -> EvaluationResult:
    result = EvaluationResult(
        evaluation_set_id=window.id,
        prediction_set_id=pset.id,
        results={**cells, "reading": {"score_reading": "raw", "th_step": 0.01}},
        frame="lafa",
        temporal_window="211->227",
        frame_digest="f" * 32,
        leakage_role="select",
    )
    pg.add(result)
    pg.flush()
    return result


@pytest.fixture()
def arms(pg: Session, tmp_path: Path) -> dict[str, Any]:
    """The scored arm and the arm scoring every term 1, evaluated and stored."""
    window = pg.get(EvaluationSet, make_window(pg, snapshot_version="flat-arm"))
    assert window is not None
    window.window_role = "training"
    frame = write_frame(tmp_path / "frame")
    out: dict[str, Any] = {"window": window}
    for name, code, scores in (
        ("scored", "term-frequency", [score for _, _, score in SCORES]),
        ("flat", "own-annotations", [1.0] * len(SCORES)),
    ):
        cells = _evaluated(window, scores, frame, tmp_path / name)
        out[name] = _result(pg, window, _arm(pg, window, code), cells)
        out[f"{name}_cells"] = cells
        out[f"{name}_root"] = tmp_path / name / "grids"
    pg.commit()
    return out


def _compare(pg: Session, arms: dict[str, Any], **payload: Any) -> dict[str, Any]:
    seen: list[tuple[Any, ...]] = []
    body = {
        "evaluation_result_id": str(arms["scored"].id),
        "baseline_evaluation_result_id": str(arms["flat"].id),
        "artifacts_root": str(arms["scored_root"]),
        "baseline_artifacts_root": str(arms["flat_root"]),
        "panels": PANELS,
        "n_resamples": 1000,
        "min_population": 1,
        "method_axis": ["method_id"],
        **payload,
    }
    result = (
        ComparePairedPanelsOperation()
        .execute(pg, body, emit=lambda *event: seen.append(event))
        .result
    )
    result["_events"] = seen
    return result


@pytest.mark.integration
def test_the_flat_arm_is_compared_at_its_one_operating_point(
    pg: Session, arms: dict[str, Any]
) -> None:
    result = _compare(pg, arms)
    assert result["operating_point"] == "reselected_per_resample"
    assert result["systems"]["a"]["flat_grid"] == {"LK": False, "NK": False, "PK": False}
    assert result["systems"]["b"]["flat_grid"] == {"LK": True, "NK": True, "PK": True}
    assert result["refused"] == []
    computed = {key: panel for key, panel in result["panels"].items() if panel["b"]}
    assert sorted(computed) == sorted(PANELS)
    for key, panel in computed.items():
        setting, aspect = key.split(":")
        flat = panel["b"]
        # Every threshold ties, and the evaluator's rule takes the lowest, as the
        # evaluator itself recorded it.
        assert flat["tau"] == pytest.approx(0.01), key
        assert arms["flat_cells"][setting][aspect]["tau"] == 0.01, key
        assert arms["flat_cells"][setting][aspect]["maxima"]["f_micro_w"]["tau"] == 0.01, key
        assert flat["tau_star_tied"] is True and flat["n_tau_at_max"] == 99, key
        # The cell cafaeval published from the predictions recomposes the flat grid.
        assert flat["estimator_parity_checked"] is True, key
        published = arms["flat_cells"][setting][aspect]["f_micro_w"]
        assert flat["estimate_own_population"] == pytest.approx(published, abs=5e-5), key
        if panel["diagnostics"]:
            assert panel["diagnostics"]["tau_b_distinct"] == 1, key
    # The panels of one protein are computed and not resampled; the others are.
    assert any(panel["diagnostics"] for panel in computed.values())
    grid_event = next(e for e in result["_events"] if e[0] == "compare_paired_panels.grid")
    assert grid_event[3] == "warning"


@pytest.mark.integration
def test_a_fixed_threshold_still_refuses_the_flat_arm(pg: Session, arms: dict[str, Any]) -> None:
    with pytest.raises(ThresholdGridUnavailableError, match="cannot be read at a fixed"):
        _compare(pg, arms, operating_point="fixed", declared_tau=0.5)


@pytest.mark.integration
def test_the_unweighted_estimator_reads_its_own_cells(pg: Session, arms: dict[str, Any]) -> None:
    """``f_micro`` against ``f_micro`` on both sides, the flat one and the scored one."""
    result = _compare(pg, arms, weighting="unweighted")
    assert result["estimator"] == "f_micro"
    assert result["systems"]["b"]["flat_grid"] == {"NK": True, "LK": True, "PK": True}
    for key, panel in result["panels"].items():
        setting, aspect = key.split(":")
        for side, name in (("a", "scored"), ("b", "flat")):
            cell = arms[f"{name}_cells"][setting][aspect]
            assert panel[side]["estimator_parity_checked"] is True, (key, side)
            assert panel[side]["stored_metric"] == pytest.approx(cell["f_micro"]), (key, side)


def _broadcast_at_the_optimum(source: Path, target: Path) -> None:
    """The scored arm's grid with each namespace's best weighted column written at every threshold.

    The likeliest producer bug, at its hardest: the slice is taken where the
    weighted micro F peaks, so the file's maximum is the published cell and the
    parity control passes it.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    names = ("tp_w", "pred_w", "tp", "pred")
    for setting in SETTINGS:
        table = pq.read_table(source / setting / GRID_FILENAME)
        spaces = table["namespace"].to_pylist()
        mass = {name: np.asarray(table[name].to_pylist(), dtype=np.float64) for name in names}
        gt = np.asarray(table["n_gt_w"].to_pylist(), dtype=np.float64)
        width = mass["tp_w"].shape[1]
        for namespace in set(spaces):
            rows = np.asarray([ns == namespace for ns in spaces])
            curve = 2 * mass["tp_w"][rows].sum(0) / (mass["pred_w"][rows].sum(0) + gt[rows].sum())
            best = int(np.argmax(curve))
            for name in names:
                mass[name][rows] = mass[name][rows][:, [best]]
        for name in names:
            flat = pa.array(mass[name].ravel().astype(np.float32), pa.float32())
            column = pa.FixedSizeListArray.from_arrays(flat, width)
            table = table.set_column(table.schema.get_field_index(name), name, column)
        (target / setting).mkdir(parents=True, exist_ok=True)
        pq.write_table(table, target / setting / GRID_FILENAME)


@pytest.mark.integration
def test_a_broadcast_at_the_optimum_is_refused_on_the_recorded_threshold(
    pg: Session, arms: dict[str, Any], tmp_path: Path
) -> None:
    """The premise first: the broadcast reproduces every published cell to parity's 5e-5."""
    from protea.core.operations import _paired_panels_bootstrap as boot
    from protea.core.operations._paired_panels_artifact import (
        NAMESPACE_TO_THREE_LETTER_CODE,
        load_setting_grid,
        read_grid_metadata,
    )

    broadcast = tmp_path / "broadcast"
    _broadcast_at_the_optimum(arms["scored_root"], broadcast)
    for setting in SETTINGS:
        path = broadcast / setting / GRID_FILENAME
        meta = read_grid_metadata(path, setting, result_id="broadcast")
        loaded = load_setting_grid(
            path, meta, variant="weighted", result_id="broadcast", accept_flat_grid=True
        )
        assert loaded.flat, setting
        for namespace, arrays in loaded.panels.items():
            cell = arms["scored_cells"][setting][NAMESPACE_TO_THREE_LETTER_CODE[namespace]]
            value = float(boot.panel_curve(arrays).max())
            assert abs(value - cell["f_micro_w"]) <= 5e-5, (setting, namespace)
    with pytest.raises(ThresholdGridUnavailableError, match="recorded the tie") as refused:
        _compare(pg, arms, artifacts_root=str(broadcast))
    taus = {cell["tau"] for cells in arms["scored_cells"].values() for cell in cells.values()}
    assert any(f"at tau {tau}" in str(refused.value) for tau in taus - {0.01})
    assert "write the reverse-cumulative curve per protein" in str(refused.value)


@pytest.mark.integration
def test_the_flat_arm_still_has_no_transport_threshold(
    pg: Session, arms: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """``declare_operating_threshold`` refuses the flat grid in the words the driver reads."""
    store = _MemoryStore()
    flat = arms["flat"]
    for setting in SETTINGS:
        store.put(
            f"eval_artifacts/{flat.id}/{setting}/{GRID_FILENAME}",
            (arms["flat_root"] / setting / GRID_FILENAME).read_bytes(),
        )
    for module in (reads, declare_module):
        monkeypatch.setattr(module, "operating_point_store", lambda: store)
    payload = {"name": "own-annotations-transport", "evaluation_result_ids": [str(flat.id)]}
    with pytest.raises(ThresholdGridUnavailableError) as refused:
        DeclareOperatingThresholdOperation().execute(pg, payload, emit=lambda *a: None)
    assert str(refused.value).startswith(f"evaluation result {flat.id}, setting ")
    assert "the pooled mass columns are identical at all 99 declared thresholds" in str(
        refused.value
    )
