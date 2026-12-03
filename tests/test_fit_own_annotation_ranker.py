"""fit_own_annotation_ranker on Postgres: what it reads of the fitting windows, and what it refuses.

On the calibration world (:mod:`tests.helpers.calibration_world`: three fitting windows
and a selection window over four photos), each target is given two own rows at every
cut, and the own annotations method writes each window's candidates. The fit reads
each fitting window's feature table, kept to its benchmark pairs, with each row's label
and fold, and refuses:

- a window that is not a fitting window, before anything is read;
- candidates sets that name other windows than the fit reads (the payload);
- a fold assignment that leaves a fold without rows (the world's nine targets fill four
  of the five folds), after the rows are read and before anything is fitted or stored.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from protea.core import method_write
from protea.core.operations import _calibration_frame as frame
from protea.core.operations import _calibration_records as records
from protea.core.operations import fit_own_annotation_ranker as fit
from protea.core.operations import run_own_annotations as own
from protea.core.operations._calibration_frame import CalibrationRefused, fit_instance, fit_window
from protea.core.operations._evidence_channel_store import store_channels
from protea.core.own_annotation_ranker.features import OWN_CHANNEL_ORDER
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from tests.helpers.calibration_world import (
    SEED,
    TARGETS,
    CalibrationWorld,
    make_calibration_world,
)
from tests.helpers.native_methods import ALIAS, TERMS

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
#: Every target's own rows at every cut: a phylogenetic and an orthology row.
OWN_ROWS = (("GO:0000002", "IBA", "GO_REF:0000033"), ("GO:0000005", "IEA", "GO_REF:0000107"))


NAMESPACES = {"P": "biological_process", "F": "molecular_function", "C": "cellular_component"}


def write_obo(tmpdir: str, _snapshot: Any, _emit: Any) -> str:
    """The ontology file of the cut's terms, as ``resolve_obo`` fetches a pivot's: its path."""
    blocks = ["format-version: 1.2\n"]
    for go_id, (aspect, parents) in TERMS.items():
        lines = [f"[Term]\nid: {go_id}\nname: {go_id}\nnamespace: {NAMESPACES[aspect]}"]
        if go_id == ALIAS[1]:
            lines.append(f"alt_id: {ALIAS[0]}")
        lines += [f"is_a: {parent}" for parent in parents]
        blocks.append("\n".join(lines) + "\n")
    path = Path(tmpdir) / "go.obo"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(blocks))
    return str(path)


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> CalibrationWorld:
    built = make_calibration_world(pg, tmp_path)
    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    monkeypatch.setattr(own, "artifact_store", lambda: built.store)
    monkeypatch.setattr(records, "calibration_store", lambda: built.store)
    monkeypatch.setattr(frame, "resolve_obo", write_obo)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    for cut, photo in built.photos.items():
        ids = built.term_ids[cut]
        pg.add_all(
            ProteinGOAnnotation(
                annotation_set_id=photo.annotation_set_id,
                protein_accession=target,
                go_term_id=ids[go_id],
                evidence_code=code,
                db_reference=reference,
            )
            for target in TARGETS
            for go_id, code, reference in OWN_ROWS
        )
        pg.flush()
        store_channels(pg, photo.id)
    pg.commit()
    return built


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    pass


def _candidates(pg: Session, world: CalibrationWorld) -> dict[str, str]:
    sets = {}
    for window in world.fitting:
        payload = {"evaluation_set_id": str(window.id)}
        result = own.RunOwnAnnotationsOperation().execute(pg, payload, emit=_quiet).result
        sets[str(window.id)] = str(result["prediction_set_id"])
    pg.commit()
    return sets


def _payload(world: CalibrationWorld, sets: dict[str, str], **changes: Any) -> dict[str, Any]:
    return {
        "name": "ranker-toy",
        "fitting_windows": world.fit_window_ids(),
        "candidate_sets": sets,
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
        **changes,
    }


@pytest.mark.integration
def test_a_fit_refuses_a_window_that_is_not_a_fitting_window(
    pg: Session, world: CalibrationWorld
) -> None:
    sets = _candidates(pg, world)
    selection = str(world.selection.id)
    payload = _payload(
        world,
        {**sets, selection: next(iter(sets.values()))},
        fitting_windows=[*world.fit_window_ids(), selection],
        information_accretion_set_ids=world.accretion,
    )
    with pytest.raises(CalibrationRefused, match="role 'validation'"):
        fit.FitOwnAnnotationRankerOperation().execute(pg, payload, emit=_quiet)


@pytest.mark.integration
def test_a_windows_rows_are_its_benchmark_candidates_labelled_by_its_gains(
    pg: Session, world: CalibrationWorld, tmp_path: Path
) -> None:
    sets = _candidates(pg, world)
    windows = frame.fitting_windows(pg, world.fit_window_ids())
    instance = fit_instance(pg, windows, SEED, 5)
    window = windows[0]
    staged = fit_window(pg, window, tmp_path / "w", world.accretion[str(window.id)], _quiet)
    piece = fit.window_slice(pg, staged, sets[str(window.id)], OWN_CHANNEL_ORDER, instance)
    keys = list(
        zip(piece.table["accession"].to_pylist(), piece.table["go_id"].to_pylist(), strict=True)
    )
    # Every target gains in biological process only: its P candidates are the rows.
    assert {t for _, t in keys} == {"GO:0000001", "GO:0000002", "GO:0000005"}
    assert set(piece.table["aspect"].to_pylist()) == {"P"}
    gained = dict(zip(keys, piece.labels.tolist(), strict=True))
    assert gained[("G1", "GO:0000005")] and not gained[("G1", "GO:0000002")]
    assert gained[("G2", "GO:0000002")] and not gained[("G2", "GO:0000005")]
    assert (
        piece.fitting.all()
        and piece.folds.tolist() == instance.folds.folds_of([a for a, _ in keys]).tolist()
    )
    inputs = fit.model_inputs([piece])
    assert inputs.categories["t0_category"] == ("NK", "LK", "PK")
    rows = fit.training_rows([piece], inputs)
    assert (
        rows.matrix.shape == (len(keys), len(rows.feature_names)) and np.isfinite(rows.labels).all()
    )


@pytest.mark.integration
def test_a_fold_without_rows_is_refused_before_anything_is_stored(
    pg: Session, world: CalibrationWorld
) -> None:
    sets = _candidates(pg, world)
    with pytest.raises(ValueError, match="hold no row to fit on"):
        fit.FitOwnAnnotationRankerOperation().execute(pg, _payload(world, sets), emit=_quiet)
    pg.rollback()
    count = select(func.count()).select_from(ModelWeights).where(ModelWeights.kind == fit.KIND)
    assert pg.execute(count).scalar_one() == 0
