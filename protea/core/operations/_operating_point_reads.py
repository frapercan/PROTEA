"""What the two operating-point operations read: results, their windows and their grids.

``declare_operating_threshold`` pools an arm's fitting-window results into a
declared threshold and ``read_operating_point`` reads one result at a declared
threshold. Both read the same things the same way: the result row, its window,
and the per-protein grids its evaluation stored, fetched from the store into a
scratch folder by the paired comparison's own fetch and loaded through its own
loader, whose gates (the footer, the population, the monotone curves) every
reader of a grid passes through.
"""

from __future__ import annotations

import contextlib
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from sqlalchemy.orm import Session

from protea.core.operating_point import cell_key
from protea.core.operations._paired_panels_artifact import (
    GRID_FILENAME,
    SETTINGS,
    GridMeta,
    SettingGrid,
    assert_settings_agree,
    grid_columns,
    grid_columns_checked,
    read_grid_metadata,
    require_variant,
    resolve_setting_file,
    setting_grid_from_table,
)
from protea.core.operations._paired_panels_bootstrap import PanelArrays
from protea.core.operations._paired_panels_panel import Side, _fetch_from_store
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

_PROJECT_ROOT = Path(__file__).resolve().parents[3]


class OperatingPointRefused(ValueError):
    """An operating-point read or declaration the operation will not make, with the reason."""


def operating_point_store() -> Any:
    """The artifact store, resolved once per call: where grids are read and documents written."""
    from protea.infrastructure.settings import load_settings
    from protea.infrastructure.storage import get_artifact_store

    return get_artifact_store(load_settings(_PROJECT_ROOT))


@dataclass(frozen=True)
class ResultRead:
    """One evaluation result, its window, and its grids in each weighting it carries."""

    result: EvaluationResult
    window: EvaluationSet
    sides: dict[str, Side]

    @property
    def result_id(self) -> str:
        return str(self.result.id)

    def cells(self, variant: str) -> dict[str, PanelArrays]:
        """Each cell's rows in one weighting, keyed ``"NK:BPO"``."""
        side = self.sides.get(variant)
        if side is None:
            return {}
        return {
            cell_key(setting, namespace): arrays
            for setting, grid in side.grids.items()
            for namespace, arrays in grid.panels.items()
        }

    def tau_grid(self) -> Any:
        """The grid the result was evaluated on, read from its first loaded file."""
        side = self.sides.get("weighted") or self.sides.get("unweighted")
        meta = None if side is None else side.meta()
        if meta is None:  # pragma: no cover - a result with no grid is refused earlier
            raise OperatingPointRefused(f"evaluation result {self.result_id} has no grid")
        return meta


def load_result(session: Session, result_id: str) -> tuple[EvaluationResult, EvaluationSet]:
    """The result row and its window, refusing either one absent."""
    try:
        key = uuid.UUID(str(result_id))
    except ValueError as exc:
        raise OperatingPointRefused(f"{result_id!r} is not an evaluation result id") from exc
    result = session.get(EvaluationResult, key)
    if result is None:
        raise OperatingPointRefused(f"no evaluation result {result_id}")
    window = session.get(EvaluationSet, result.evaluation_set_id)
    if window is None:
        raise OperatingPointRefused(
            f"evaluation result {result_id} names window {result.evaluation_set_id}, which is gone"
        )
    return result, window


def fetch_result_grids(store: Any, result_id: str, root: Path) -> list[str]:
    """Copy the result's per-setting grid files from the store under ``root``; the settings found.

    The paired comparison's fetch (``_paired_panels_panel._fetch_from_store``): a
    setting that holds only the legacy single-threshold table is fetched too, so
    the loader refuses it by that name rather than reading the setting as absent.
    """
    found = _fetch_from_store(store, result_id, SETTINGS, root)
    if not found:
        raise OperatingPointRefused(
            f"evaluation result {result_id} stored no {GRID_FILENAME} for any setting, so there "
            "is no per-protein grid to read a threshold on; re-run evaluate_prediction_set"
        )
    return found


class _GridFiles:
    """One result's grid files, each read once for every weighting read from it.

    The footer, the column names and the table of a file are read on first use
    and kept. The table holds the columns of every weighting asked for that the
    file carries; each weighting takes its own columns from it, through the
    gates ``load_setting_grid`` passes them through.
    """

    def __init__(self, result_id: str, variants: tuple[str, ...]) -> None:
        self._result_id = result_id
        self._variants = variants
        self._metas: dict[Path, GridMeta] = {}
        self._names: dict[Path, set[str]] = {}
        self._tables: dict[Path, Any] = {}

    def meta(self, path: Path, setting: str) -> GridMeta:
        if path not in self._metas:
            self._metas[path] = read_grid_metadata(path, setting, result_id=self._result_id)
        return self._metas[path]

    def grid(self, path: Path, meta: GridMeta, variant: str) -> SettingGrid:
        """The weighting's grid, gated as ``load_setting_grid`` gates it, from the file read once."""
        import pyarrow.parquet as pq

        if path not in self._names:
            self._names[path] = set(pq.read_schema(path).names)
        present = self._names[path]
        wanted = grid_columns_checked(path, meta, variant, present, result_id=self._result_id)
        if path not in self._tables:
            every = [name for v in self._variants for name in grid_columns(v) if name in present]
            self._tables[path] = pq.read_table(path, columns=list(dict.fromkeys(every)))
        table = self._tables[path].select(wanted)
        return setting_grid_from_table(table, meta, variant, result_id=self._result_id)


def load_sides(
    result_id: str,
    root: Path,
    provenance: dict[str, Any],
    settings: tuple[str, ...],
    variants: tuple[str, ...],
) -> dict[str, Side]:
    """Each weighting's side of one result fetched under ``root``, each grid file read once.

    ``load_side``'s gates in ``load_side``'s order, weighting by weighting and
    setting by setting, so a file is refused for the reason one ``load_side`` per
    weighting gives it; only the reads are shared (:class:`_GridFiles`).
    """
    files = _GridFiles(result_id, variants)
    sides: dict[str, Side] = {}
    for variant in variants:
        grids: dict[str, SettingGrid] = {}
        for setting in settings:
            path = resolve_setting_file(root, setting, result_id=result_id)
            if path is None:
                continue
            meta = files.meta(path, setting)
            require_variant(meta, variant, result_id=result_id)
            grids[setting] = files.grid(path, meta, variant)
        if not grids:  # pragma: no cover - fetch_result_grids refuses a result without one
            raise OperatingPointRefused(f"evaluation result {result_id} has no grid to read")
        assert_settings_agree(result_id, {name: grid.meta for name, grid in grids.items()})
        sides[variant] = Side(result_id, root, provenance, grids)
    return sides


def read_result(
    session: Session,
    store: Any,
    result_id: str,
    variants: tuple[str, ...],
    stack: contextlib.ExitStack,
) -> ResultRead:
    """The result, its window and its grids in ``variants``, refusing a weighting it lacks."""
    result, window = load_result(session, result_id)
    root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="protea_operating_")))
    settings = tuple(fetch_result_grids(store, str(result.id), root))
    provenance = {"id": str(result.id), "results": result.results or {}}
    sides = load_sides(str(result.id), root, provenance, settings, variants)
    return ResultRead(result, window, sides)


def score_reading_of(result: EvaluationResult) -> str:
    """How a result read its scores before thresholding; a result before ADR-D55 read them raw."""
    reading = (result.results or {}).get("reading") or {}
    return str(reading.get("score_reading") or "raw")


__all__ = [
    "OperatingPointRefused",
    "ResultRead",
    "fetch_result_grids",
    "load_result",
    "load_sides",
    "operating_point_store",
    "read_result",
    "score_reading_of",
]
