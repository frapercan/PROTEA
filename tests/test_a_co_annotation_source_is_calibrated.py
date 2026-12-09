"""A co-annotation source in a regime calibration: its kind, then a fit over its sets.

The kind, ``co_annotation``, is declared where every source kind is: the stratum's kinds,
the payloads that name a source and the ladder's sub-source labels. It is a source
without donors, as a count map is: its rows have no route (``no_donor``) and the
target's placement band.

Against Postgres (``--with-postgres``), on the calibration world built ``knowing``
(:func:`tests.helpers.calibration_world.make_calibration_world`): every target holds
GO:0000006 (molecular function) and GO:0000004 (cellular component) at every cut, as a
truth member, so it gains in biological process with limited knowledge.
``run_co_annotation`` writes a set on every window (noisy-OR, shrinkage 1, the
experimental population), and a regime calibration fits a source of kind
``co_annotation`` over the fitting windows' sets, then applies it on the selection
window.

Worked by hand: in biological process the members holding a term of it are D1, D2 and D3
(the targets, members too, hold none of it), so the priors are GO:0000001 and GO:0000002
1/3 (D1) and GO:0000005 2/3 (D2 and D3). Each target reads its leaves of the other two
aspects: GO:0000006, held with a term of biological process by D1 alone, gives GO:0000001
and GO:0000002 (1 + 1/3) / 2 = 2/3 and GO:0000005 (0 + 2/3) / 2, under its prior;
GO:0000004, held so by D3 alone, gives GO:0000005 (1 + 2/3) / 2 = 5/6 and the other two
(0 + 1/3) / 2, under theirs. With the prior as the leak, GO:0000001 and GO:0000002 score
1 - (2/3)(1/2) = 2/3 and GO:0000005 1 - (1/3)(1/2) = 5/6. The targets hold every term a
member holds in the two other aspects, so they have no other row, and every target's rows
hold a term it gains and one it does not.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core.calibration.calibration_stratum import NO_ROUTE, SOURCE_KINDS
from protea.core.declared_coverage import COVERED_KNOWLEDGE_CATEGORIES
from protea.core.ladder_declaration import LadderDeclaration
from protea.core.method_seal import method_identity
from protea.core.operations import _calibration_frame as frame
from protea.core.operations import _calibration_records as records
from protea.core.operations import _operating_point_reads as reads
from protea.core.operations import run_co_annotation as co_annotation
from protea.core.operations._calibration_payload import (
    FitCalibratedMaximumPayload,
    FitRegimeCalibrationPayload,
)
from protea.core.operations.apply_regime_calibration import ApplyRegimeCalibrationOperation
from protea.core.operations.fit_regime_calibration import FitRegimeCalibrationOperation
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from tests.helpers.calibration_world import (
    GAINS,
    SEED,
    TARGETS,
    CalibrationWorld,
    make_calibration_world,
)
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import ALIAS, TERMS

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
NAMESPACES = {"P": "biological_process", "F": "molecular_function", "C": "cellular_component"}
WINDOW = "4228a366-3dc4-4c30-b4a4-287482a59edf"
SET = "6ab4cbfd-711d-432f-be6c-2ad1738cd438"
WEIGHTS = "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"

#: Each target's rows, worked by hand above.
EXPECTED = {"GO:0000001": 2 / 3, "GO:0000002": 2 / 3, "GO:0000005": 5 / 6}


# The kind, where kinds are declared --------------------------------------------------


def _source(kind: str, **fit_inputs: Any) -> dict[str, Any]:
    return {
        "label": "co-annotation",
        "kind": kind,
        "channel": "truth",
        "fit_inputs": fit_inputs or {"prediction_sets": {WINDOW: SET}},
    }


def _fit_payload(kind: str) -> dict[str, Any]:
    return {
        "name": "ladder-toy-co-annotation",
        "fitting_windows": [WINDOW],
        "sources": [_source(kind)],
        "strata": ["cell", "source", "channel", "route", "identity_band"],
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": {WINDOW: WEIGHTS},
    }


def test_the_kind_is_declared_where_every_source_kind_is() -> None:
    assert "co_annotation" in SOURCE_KINDS
    fit = FitRegimeCalibrationPayload.model_validate(_fit_payload("co_annotation"))
    assert [s.kind for s in fit.sources] == ["co_annotation"]
    # Rung 8 reads it as a sub-source through its out-of-fold artifact.
    maximum = FitCalibratedMaximumPayload.model_validate(
        {
            "name": "ladder-toy-maximum",
            "fitting_windows": [WINDOW],
            "sub_sources": [
                _source("co_annotation", out_of_fold_weights_id=WEIGHTS, label_in_weights="ours")
            ],
            "folds": {"count": 5, "seed": SEED},
            "information_accretion_set_ids": {WINDOW: WEIGHTS},
        }
    )
    assert [s.kind for s in maximum.sub_sources] == ["co_annotation"]
    # The ladder names a sub-source's calibration by its kind and its channel.
    declared = LadderDeclaration.model_validate(
        {
            "rung": "regime_calibration",
            "role": "sub_source_calibration",
            "label": "co_annotation_truth",
            "stack_version": 2,
        }
    )
    assert declared.label == "co_annotation_truth"


@pytest.mark.parametrize("kind", ["co_annotations", "coannotation", "co-annotation"])
def test_a_kind_spelled_otherwise_is_refused(kind: str) -> None:
    with pytest.raises(ValidationError) as refused:
        FitRegimeCalibrationPayload.model_validate(_fit_payload(kind))
    assert ("sources", 0, "kind") in [tuple(e["loc"]) for e in refused.value.errors()]


# A fit over co-annotation sets ---------------------------------------------------------


def _obo() -> str:
    blocks = ["format-version: 1.2\n"]
    for go_id, (aspect, parents) in TERMS.items():
        lines = [f"[Term]\nid: {go_id}\nname: {go_id}\nnamespace: {NAMESPACES[aspect]}"]
        if go_id == ALIAS[1]:
            lines.append(f"alt_id: {ALIAS[0]}")
        lines += [f"is_a: {parent}" for parent in parents]
        blocks.append("\n".join(lines) + "\n")
    return "\n".join(blocks)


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
    built = make_calibration_world(pg, tmp_path, knowing=True)

    def obo(tmpdir: str, _snapshot: Any, _emit: Any) -> str:
        path = Path(tmpdir) / "go.obo"
        path.write_text(_obo())
        return str(path)

    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    monkeypatch.setattr(co_annotation, "artifact_store", lambda: built.store)
    monkeypatch.setattr(records, "calibration_store", lambda: built.store)
    monkeypatch.setattr(reads, "operating_point_store", lambda: built.store)
    monkeypatch.setattr(frame, "resolve_obo", obo)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    return built


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    pass


def _co_annotation(pg: Session, window: EvaluationSet) -> str:
    payload = {
        "evaluation_set_id": str(window.id),
        "population": "experimental",
        "join": "noisy_or",
        "shrinkage": 1.0,
        "_job_id": str(make_job(pg, "run_co_annotation")),
    }
    result = co_annotation.RunCoAnnotationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["prediction_set_id"])


def _scores(pg: Session, set_id: str) -> dict[str, dict[str, float]]:
    found: dict[str, dict[str, float]] = {}
    for accession, go_id, score in pg.execute(
        text(
            "SELECT s.protein_accession, t.go_id, u.score FROM prediction_score s "
            "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
            "JOIN go_term t ON t.id = u.go_term_id WHERE s.prediction_set_id = :s"
        ),
        {"s": set_id},
    ):
        found.setdefault(accession, {})[go_id] = score
    return found


def _fit(
    pg: Session, world: CalibrationWorld, sets: dict[str, str], strata: list[str], name: str
) -> str:
    fitting = {window: sets[window] for window in world.fit_window_ids()}
    payload = {
        "name": name,
        "fitting_windows": world.fit_window_ids(),
        "sources": [_source("co_annotation", prediction_sets=fitting)],
        "strata": strata,
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
        "_job_id": str(make_job(pg, "fit_regime_calibration")),
    }
    result = FitRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["weights_id"])


@pytest.mark.integration
def test_a_co_annotation_source_is_calibrated_as_a_source_without_a_donor(
    pg: Session, world: CalibrationWorld
) -> None:
    sets = {str(w.id): _co_annotation(pg, w) for w in world.windows}
    for window in world.windows:
        scores = _scores(pg, sets[str(window.id)])
        assert scores.keys() == set(TARGETS), window.id
        for target in TARGETS:
            assert scores[target] == pytest.approx(EXPECTED, rel=1e-6), (window.id, target)
            # Every target's rows hold a term it gains and one it does not.
            assert scores[target].keys() & GAINS[target]
            assert scores[target].keys() - GAINS[target]
    every_key = ["cell", "source", "channel", "route", "identity_band"]
    weights = _fit(pg, world, sets, every_key, "toy-regime-co-annotation")
    document = records.read_fit(pg, world.store, weights, ("regime_calibration",)).document
    assert document["recipe"]["sources"] == [
        {"label": "co-annotation", "kind": "co_annotation", "channel": "truth"}
    ]
    entry = document["sources"]["co-annotation"]
    assert entry["kind"] == "co_annotation"
    # The targets gain with limited knowledge, and the source has no donor: no route, and
    # the target's own placement band (80 % on every fitting photo).
    keys = {row["stratum"] for row in entry["record"]["before"]}
    assert keys == {f"LK:BPO|co-annotation|truth|{NO_ROUTE}|60-90"}
    assert entry["stratum_values"] == {"channel": ["truth"], "route": [NO_ROUTE], "band": ["60-90"]}
    assert set(entry["declared_thresholds"]) == {"LK:BPO"}
    # Applied on the selection window, where the placement is 95 %, a band no fitting
    # window held, by a fit that does not key the band.
    routes = ["cell", "source", "channel", "route"]
    by_route = _fit(pg, world, sets, routes, "toy-regime-co-annotation-routes")
    selection = str(world.selection.id)
    applied = (
        ApplyRegimeCalibrationOperation()
        .execute(
            pg,
            {
                "calibration_weights_id": by_route,
                "evaluation_set_id": selection,
                "inputs": {"co-annotation": sets[selection]},
                "_job_id": str(make_job(pg, "apply_regime_calibration")),
            },
            emit=_quiet,
        )
        .result
    )
    pg.commit()
    written = applied["sets"]["co-annotation"]
    assert written["rows"] > 0
    calibrated = _scores(pg, written["prediction_set_id"])
    assert calibrated.keys() == set(TARGETS)
    # The source declares the knowledge categories it writes rows for, the calibrated set
    # carries the declaration on, and the method seal reads both stored rows.
    for set_id in (sets[selection], written["prediction_set_id"]):
        row = pg.execute(text("SELECT * FROM prediction_set WHERE id = :p"), {"p": set_id})
        stored = dict(row.mappings().one())
        assert stored["meta"][COVERED_KNOWLEDGE_CATEGORIES] == [
            "limited_knowledge",
            "partial_knowledge",
        ]
        method_identity(stored)
