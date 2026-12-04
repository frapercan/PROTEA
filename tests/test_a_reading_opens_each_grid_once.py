"""``read_operating_point`` reads each grid file once, and sorts a cell's rows into strata in one pass.

A reading needs both weightings of each setting's grid. It loaded each file once
per weighting (``load_side`` per variant), so every grid was read twice. Now one
reading reads each file once (``load_sides``) and each weighting takes its own
columns from it, through the gates ``load_setting_grid`` passes them through, in
the same order. The strata of a cell were found by scanning the cell's rows once
per stratum and weighting; now each weighting's rows are sorted into the strata
in one pass. Both are held here to what they replace, exactly.
"""

from __future__ import annotations

import contextlib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest

from protea.core.operating_point import DeclaredThreshold
from protea.core.operations import read_operating_point as read_module
from protea.core.operations._evaluate_prediction_set_grid_artifact import tau_grid_for
from protea.core.operations._operating_point_reads import load_sides
from protea.core.operations._paired_panels_artifact import (
    GRID_FILENAME,
    SETTINGS,
    ThresholdGridUnavailableError,
)
from protea.core.operations._paired_panels_bootstrap import PanelArrays
from protea.core.operations._paired_panels_panel import load_side
from protea.core.window_placement import TargetPlacement
from tests.helpers.paired_panels import write_grid_parquet

TH_STEP = 0.25
TAUS = np.asarray(tau_grid_for(TH_STEP))
NAMESPACES = ("biological_process", "molecular_function", "cellular_component")
VARIANTS = ("weighted", "unweighted")
RESULT = "00000000-0000-0000-0000-00000000abcd"


def _descending(rng: np.random.Generator, high: int) -> np.ndarray:
    return np.sort(rng.integers(0, high, len(TAUS)))[::-1].astype(np.float64)


def _rows(rng: np.random.Generator, setting: str, n: int) -> list[dict[str, Any]]:
    """Valid grid rows in both weightings: falling masses, tp within pred and the truth."""
    rows = []
    for i in range(n):
        pred = _descending(rng, 6)
        tp = np.minimum(pred, _descending(rng, 4))
        n_gt = float(tp.max() + rng.integers(1, 3))
        scale = float(rng.choice([0.0, 0.5, 1.5, 2.0]))
        rows.append(
            {
                "accession": f"{setting}{i:03d}",
                "namespace": NAMESPACES[i % 3],
                "tp": tp * scale,
                "pred": pred * scale,
                "n_gt": n_gt * scale,
                "tp_u": tp,
                "pred_u": pred,
                "n_gt_u": n_gt,
            }
        )
    # A protein whose masses fall along the grid in both weightings, so no file is flat.
    rows[0].update(
        tp=np.array([4.0, 2.0, 0.0]),
        pred=np.array([10.0, 6.0, 2.0]),
        n_gt=6.0,
        tp_u=np.array([2.0, 1.0, 0.0]),
        pred_u=np.array([5.0, 3.0, 1.0]),
        n_gt_u=3.0,
    )
    return rows


def _write(root: Path, seed: int, variants: tuple[str, ...] = VARIANTS, **kwargs: Any) -> None:
    rng = np.random.default_rng(seed)
    for setting in SETTINGS:
        write_grid_parquet(
            root / setting / GRID_FILENAME,
            _rows(rng, setting, 40),
            th_step=TH_STEP,
            setting=setting,
            variants=variants,
            **kwargs,
        )


def _one_load_per_weighting(root: Path) -> dict[str, Any]:
    provenance = {"id": RESULT, "results": {}}
    with contextlib.ExitStack() as stack:
        return {
            variant: load_side(RESULT, str(root), provenance, stack, (SETTINGS, variant))
            for variant in VARIANTS
        }


def _assert_same_sides(a: dict[str, Any], b: dict[str, Any]) -> None:
    assert list(a) == list(b)
    for variant in a:
        side_a, side_b = a[variant], b[variant]
        assert (side_a.result_id, side_a.root, side_a.provenance) == (
            side_b.result_id,
            side_b.root,
            side_b.provenance,
        )
        assert list(side_a.grids) == list(side_b.grids)
        for setting, grid_a in side_a.grids.items():
            grid_b = side_b.grids[setting]
            assert (grid_a.setting, grid_a.variant, grid_a.flat) == (
                grid_b.setting,
                grid_b.variant,
                grid_b.flat,
            )
            meta_a, meta_b = grid_a.meta, grid_b.meta
            assert (meta_a.setting, meta_a.th_step, meta_a.variants, meta_a.values) == (
                meta_b.setting,
                meta_b.th_step,
                meta_b.variants,
                meta_b.values,
            )
            assert meta_a.tau_grid.tobytes() == meta_b.tau_grid.tobytes()
            assert list(grid_a.panels) == list(grid_b.panels)
            for namespace, panel_a in grid_a.panels.items():
                panel_b = grid_b.panels[namespace]
                assert panel_a.accessions == panel_b.accessions
                for name in ("tp", "pred", "n_gt"):
                    x, y = getattr(panel_a, name), getattr(panel_b, name)
                    assert x.dtype == y.dtype and x.tobytes() == y.tobytes(), (setting, name)


class TestEachGridIsReadOnce:
    @pytest.mark.parametrize("seed", [0, 1, 2])
    def test_the_sides_are_those_of_one_load_per_weighting(self, tmp_path: Path, seed: int) -> None:
        _write(tmp_path, seed)
        provenance = {"id": RESULT, "results": {}}
        _assert_same_sides(
            load_sides(RESULT, tmp_path, provenance, SETTINGS, VARIANTS),
            _one_load_per_weighting(tmp_path),
        )

    def test_one_table_read_per_file(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        _write(tmp_path, 3)
        reads: list[str] = []
        read_table = pq.read_table

        def counted(path: Any, *args: Any, **kwargs: Any) -> Any:
            reads.append(Path(path).parent.name)
            return read_table(path, *args, **kwargs)

        monkeypatch.setattr(pq, "read_table", counted)
        _one_load_per_weighting(tmp_path)
        assert sorted(reads) == sorted([*SETTINGS, *SETTINGS])
        reads.clear()
        load_sides(RESULT, tmp_path, {"id": RESULT, "results": {}}, SETTINGS, VARIANTS)
        assert sorted(reads) == sorted(SETTINGS)

    @pytest.mark.parametrize(
        ("variants", "extra"),
        [(("weighted",), None), (VARIANTS, {"tau": [0.5] * 40})],
        ids=["a-weighting-the-file-lacks", "a-single-threshold-column"],
    )
    def test_a_refusal_is_the_one_a_load_per_weighting_gives(
        self, tmp_path: Path, variants: tuple[str, ...], extra: dict[str, Any] | None
    ) -> None:
        _write(tmp_path, 4, variants=variants, extra_columns=extra)
        with pytest.raises(ThresholdGridUnavailableError) as expected:
            _one_load_per_weighting(tmp_path)
        with pytest.raises(ThresholdGridUnavailableError) as raised:
            load_sides(RESULT, tmp_path, {"id": RESULT, "results": {}}, SETTINGS, VARIANTS)
        assert str(raised.value) == str(expected.value)


def _strata_as_they_were(
    read: Any, declared: DeclaredThreshold, placement: dict[str, Any], p: Any
) -> list[dict[str, Any]]:
    """``strata_rows`` before this change, verbatim but for the module prefix."""

    def _subset(arrays: PanelArrays, keep: set[str]) -> PanelArrays:
        order = np.array(
            [i for i, acc in enumerate(arrays.accessions) if acc in keep], dtype=np.int64
        )
        return arrays.take(order)

    out = []
    axes = [axis for axis in read_module.STRATUM_AXES if axis in p.axes]
    weighted, unweighted = read.cells("weighted"), read.cells("unweighted")
    meta = read.tau_grid()
    for cell in sorted(set(weighted) & set(unweighted)):
        if cell not in declared.taus:
            continue
        index = meta.tau_index(declared.tau(cell))
        groups: dict[tuple[str, ...], set[str]] = {}
        for accession in unweighted[cell].accessions:
            groups.setdefault(read_module._bands(placement, accession, axes), set()).add(accession)
        for bands, members in sorted(groups.items()):
            reading = read_module.cell_reading(
                _subset(weighted[cell], members),
                _subset(unweighted[cell], members),
                index,
                meta.tau_grid,
            )
            setting, aspect = cell.split(":")
            placed = dict(zip(axes, bands, strict=True))
            out.append(
                {
                    "cell": cell,
                    "setting": setting,
                    "aspect": aspect,
                    **placed,
                    "small": reading["n"] < p.min_population,
                    "at_grid_edge": declared.at_grid_edge[cell],
                    **{name: reading.get(name) for name in read_module.STRATUM_METRICS},
                }
            )
    return out


def _panel(rng: np.random.Generator, accessions: list[str]) -> PanelArrays:
    n = len(accessions)
    pred = np.sort(rng.integers(0, 9, (n, len(TAUS))), axis=1)[:, ::-1].astype(np.float64)
    tp = np.minimum(pred, np.sort(rng.integers(0, 6, (n, len(TAUS))), axis=1)[:, ::-1])
    n_gt = tp.max(axis=1) + rng.integers(1, 4, n)
    return PanelArrays(tuple(accessions), tp, pred, n_gt.astype(np.float64))


def _reading(rng: np.random.Generator, cells: list[str], n: int) -> tuple[Any, dict[str, Any]]:
    """Cells whose weighted rows are a shuffled subset of the unweighted ones, and a placement."""
    weighted, unweighted, placement = {}, {}, {}
    for c, cell in enumerate(cells):
        accessions = [f"C{c}P{i}" for i in range(n)]
        unweighted[cell] = _panel(rng, accessions)
        kept = [a for a in accessions if rng.random() < 0.8]
        weighted[cell] = _panel(rng, list(rng.permutation(kept)) if kept else [])
        for accession in accessions:
            identity = None if rng.random() < 0.2 else float(rng.choice([25.0, 45.0, 75.0, 95.0]))
            placement[accession] = TargetPlacement(
                int(rng.choice([300, 700, 1500, 3000])),
                identity,
                None if identity is None else 100.0,
            )
    grid = SimpleNamespace(
        tau_grid=TAUS, tau_index=lambda tau: int(np.flatnonzero(np.isclose(TAUS, tau))[0])
    )
    cells_by = {"weighted": weighted, "unweighted": unweighted}
    return SimpleNamespace(
        cells=lambda variant: cells_by[variant], tau_grid=lambda: grid
    ), placement


class TestTheStrataAreTheSame:
    @pytest.mark.parametrize("seed", [0, 1, 2, 3])
    @pytest.mark.parametrize(
        "axes",
        [
            ["category", "aspect", "homology", "length"],
            ["category", "aspect", "homology"],
            ["category", "aspect", "length"],
            ["category", "aspect"],
        ],
        ids=["both-axes", "homology", "length", "no-axis"],
    )
    def test_every_row_of_every_cell(self, seed: int, axes: list[str]) -> None:
        rng = np.random.default_rng(seed)
        cells = ["NK:BPO", "LK:MFO", "PK:CCO", "PK:BPO"]
        read, placement = _reading(rng, cells, 60)
        declared = DeclaredThreshold(
            "w",
            "operating_threshold",
            TH_STEP,
            {cell: float(TAUS[i % len(TAUS)]) for i, cell in enumerate(cells[:3])},
            {cell: i == 0 for i, cell in enumerate(cells[:3])},
        )
        p = SimpleNamespace(axes=axes, min_population=10)
        rows = list(read_module.strata_rows(read, declared, placement, p))
        assert rows == _strata_as_they_were(read, declared, placement, p)
        assert rows, "the fixture read no stratum"
