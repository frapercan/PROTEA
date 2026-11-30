"""On Postgres: what the evaluator staged is rebuilt byte for byte, and the old copies can go.

The window is the small cut of ``tests/helpers/native_methods.py``, its truth a parquet
in a local store, and the prediction set stores its scores as a scored set does, one
``prediction_score`` row per protein. The inputs are staged by the operation's own
staging step (``EvaluatePredictionSetOperation._stage_evaluator_inputs``), so what the
rebuild is compared with is what an evaluation writes, not what this test thinks it
writes.

Three things are pinned:

* a result written since 2026-11-30 stores the window's inputs once and its prediction
  file nowhere, and its zip, built on demand, holds the bytes the run staged;
* a rebuilt file whose rows changed after the run is refused, naming both digests;
* the copies a result from before stored under its own prefix are proved rebuildable,
  each one, by ``scripts/delete_rebuildable_evaluation_inputs.py``, which lists them
  with their bytes, keeps the one whose stored bytes were replaced, and deletes only
  when told to; after which the old result's zip still holds every file it recorded.
"""

from __future__ import annotations

import hashlib
import importlib.util
import io
import sys
import uuid
import zipfile
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import insert, update
from sqlalchemy.orm import Session

from protea.core.evaluation import load_evaluation_data_for_set
from protea.core.operations import evaluate_prediction_set as operation
from protea.core.operations._evaluate_prediction_set_artifacts import write_gt
from protea.core.operations._evaluate_prediction_set_helpers import (
    artifacts_record,
    eval_artifact_key,
)
from protea.core.operations._evaluate_prediction_set_setup import (
    _EvalInputs,
    _PipelineCtx,
    terms_of_interest_record,
    window_terms_of_interest,
)
from protea.core.operations._evaluation_inputs import (
    PREDICTION_FILE,
    RebuiltFileDiffers,
    recorded_files,
    store_evaluation_files,
)
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.prediction_score import PredictionScore
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.services import _evaluation_artifact_files as served
from tests.helpers.native_methods import World, make_world
from tests.helpers.prediction_sets import make_parents, make_prediction_set
from tests.test_run_count_map import pg  # noqa: F401

_SCRIPT = (
    Path(__file__).resolve().parents[1] / "scripts" / "delete_rebuildable_evaluation_inputs.py"
)
_spec = importlib.util.spec_from_file_location("delete_rebuildable_evaluation_inputs", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = importlib.util.module_from_spec(_spec)
sys.modules["delete_rebuildable_evaluation_inputs"] = script
_spec.loader.exec_module(script)

#: The scores the set stores, per target: (term, score).
SCORES = {
    "T1": [("GO:0000006", 0.8), ("GO:0000003", 0.4)],
    "T2": [("GO:0000004", 0.7)],
    "T3": [("GO:0000005", 0.6), ("GO:0000002", 0.1)],
}


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:  # noqa: F811
    built = make_world(pg, tmp_path)
    monkeypatch.setattr("protea.core._evaluation_groundtruth._store", lambda: built.store)
    monkeypatch.setattr(served, "_artifact_store", lambda: built.store)
    # The staging resolves the pivot's OBO; nothing here parses it.
    monkeypatch.setattr(
        operation, "resolve_obo", lambda tmpdir, _snapshot, _emit: str(Path(tmpdir) / "go.obo")
    )
    return built


def _scored_set(session: Session, world: World) -> uuid.UUID:
    set_id = make_prediction_set(session, make_parents(session), {})
    session.execute(
        insert(PredictionScore.__table__),
        [
            {
                "prediction_set_id": set_id,
                "protein_accession": protein,
                "go_term_ids": [world.term_ids[term] for term, _ in pairs],
                "scores": [score for _, score in pairs],
            }
            for protein, pairs in SCORES.items()
        ],
    )
    session.commit()
    return set_id


def _stage(
    session: Session, world: World, set_id: uuid.UUID, root: Path, reading: str = "raw"
) -> dict[str, Any]:
    """Stage the inputs through the operation's own step, as an evaluation does."""
    window = world.window
    data, pivot = load_evaluation_data_for_set(session, window)
    rule, terms = window_terms_of_interest(session, window, pivot)
    inputs = _EvalInputs(
        eval_set_id=window.id,
        pred_set_id=set_id,
        eval_set=window,
        pred_set=session.get(PredictionSet, set_id),
        data=data,
        snapshot=session.get(OntologySnapshot, pivot),
        pivot_snapshot_id=pivot,
        toi_go_ids=terms,
        toi_rule=rule,
    )
    payload = operation.EvaluatePredictionSetPayload(
        evaluation_set_id=str(window.id), prediction_set_id=str(set_id), score_reading=reading
    )
    ctx = _PipelineCtx(inputs=inputs, result_id=uuid.uuid4(), artifact_store=world.store)
    root.mkdir(parents=True)
    operation.EvaluatePredictionSetOperation()._stage_evaluator_inputs(
        session, payload, ctx, root, _quiet
    )
    # What only the run produces, standing in for cafaeval's tables.
    (root / "PK").mkdir()
    (root / "PK" / "evaluation_all.tsv").write_text("ns\ttau\tf\nbiological_process\t0.5\t0.4\n")
    return {
        "reading": {"score_reading": reading, "th_step": 0.01},
        "terms_of_interest": terms_of_interest_record(
            rule, terms, str(root / "terms_of_interest.txt")
        ),
        "data": data,
    }


def _new_result(
    session: Session, world: World, set_id: uuid.UUID, root: Path, reading: str = "raw"
) -> EvaluationResult:
    """A result as one is written since 2026-11-30."""
    staged = _stage(session, world, set_id, root, reading)
    result_id = uuid.uuid4()
    stored = store_evaluation_files(world.store, result_id, root)
    record = artifacts_record(stored.owned, stored.shared_inputs, stored.rebuilt_on_demand)
    row = EvaluationResult(
        id=result_id,
        evaluation_set_id=world.window.id,
        prediction_set_id=set_id,
        results={
            "artifacts": record,
            "reading": staged["reading"],
            "terms_of_interest": staged["terms_of_interest"],
        },
    )
    session.add(row)
    session.commit()
    return row


def _old_result(session: Session, world: World, set_id: uuid.UUID, root: Path) -> EvaluationResult:
    """A result as one was written before: every staged file under its own prefix."""
    staged = _stage(session, world, set_id, root)
    write_gt(staged["data"].known, str(root / "known_terms.tsv"))
    result_id = uuid.uuid4()
    digests: dict[str, str] = {}
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        key = eval_artifact_key(result_id, path.relative_to(root).as_posix())
        world.store.put(key, path)
        digests[key] = _sha(path)
    row = EvaluationResult(
        id=result_id,
        evaluation_set_id=world.window.id,
        prediction_set_id=set_id,
        results={
            "artifacts": {"keys": list(digests), "sha256": digests},
            "reading": staged["reading"],
            "terms_of_interest": staged["terms_of_interest"],
        },
    )
    session.add(row)
    session.commit()
    return row


def _zip(session: Session, result: EvaluationResult, workdir: Path) -> dict[str, bytes]:
    workdir.mkdir(parents=True, exist_ok=True)
    files = recorded_files(result.id, result.results)
    bundle = served.write_evaluation_artifacts_zip(session, result, files, workdir)
    with zipfile.ZipFile(io.BytesIO(bundle.read_bytes())) as archive:
        return {name: archive.read(name) for name in archive.namelist()}


@pytest.mark.integration
def test_a_new_result_stores_its_inputs_once_and_its_zip_holds_what_the_run_staged(
    pg: Session,  # noqa: F811
    world: World,
    tmp_path: Path,
) -> None:
    set_id = _scored_set(pg, world)
    first = _new_result(pg, world, set_id, tmp_path / "first")
    second = _new_result(pg, world, set_id, tmp_path / "second")

    record = second.results["artifacts"]
    assert sorted(record["shared_inputs"]) == [
        "gt_LK.tsv",
        "gt_NK.tsv",
        "gt_PK.tsv",
        "pk_known_terms.tsv",
        "terms_of_interest.txt",
    ]
    assert record["shared_inputs"] == first.results["artifacts"]["shared_inputs"]
    assert list(record["rebuilt_on_demand"]) == [PREDICTION_FILE]
    assert not world.store.exists(eval_artifact_key(second.id, PREDICTION_FILE))
    assert record["keys"] == [eval_artifact_key(second.id, "PK/evaluation_all.tsv")]

    archive = _zip(pg, second, tmp_path / "zip")

    staged = tmp_path / "second"
    assert sorted(archive) == sorted(
        p.relative_to(staged).as_posix() for p in staged.rglob("*") if p.is_file()
    )
    for name, body in archive.items():
        assert body == (staged / name).read_bytes(), name
    assert archive[PREDICTION_FILE].decode().splitlines()[0] == "T1\tGO:0000003\t0.4000"


@pytest.mark.integration
def test_a_prediction_file_rebuilt_block_by_block_is_the_one_the_run_wrote_whole(
    pg: Session,  # noqa: F811
    world: World,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One target per block, and a percentile reading, which re-reads the whole file."""
    from protea.core.operations import _evaluation_input_rebuild as rebuild

    monkeypatch.setattr(rebuild, "TARGETS_PER_BLOCK", 1)
    set_id = _scored_set(pg, world)
    result = _new_result(pg, world, set_id, tmp_path / "run", reading="percentile_rank")

    archive = _zip(pg, result, tmp_path / "zip")

    staged = (tmp_path / "run" / PREDICTION_FILE).read_bytes()
    assert archive[PREDICTION_FILE] == staged
    # The percentile reading rewrote the staged file; the rebuild read it the same way.
    assert staged.decode().splitlines()[0] == "T1\tGO:0000003\t0.400000"


@pytest.mark.integration
def test_a_prediction_file_whose_rows_changed_after_the_run_is_refused(
    pg: Session,  # noqa: F811
    world: World,
    tmp_path: Path,
) -> None:
    set_id = _scored_set(pg, world)
    result = _new_result(pg, world, set_id, tmp_path / "run")
    pg.execute(
        update(PredictionScore.__table__)
        .where(PredictionScore.__table__.c.protein_accession == "T2")
        .values(scores=[0.9])
    )
    pg.commit()

    with pytest.raises(RebuiltFileDiffers) as refused:
        _zip(pg, result, tmp_path / "zip")

    assert PREDICTION_FILE in str(refused.value)
    assert result.results["artifacts"]["rebuilt_on_demand"][PREDICTION_FILE] in str(refused.value)


@pytest.mark.integration
def test_the_copies_of_a_result_from_before_are_proved_listed_and_deleted_only_when_told(
    pg: Session,  # noqa: F811
    world: World,
    tmp_path: Path,
) -> None:
    set_id = _scored_set(pg, world)
    _new_result(pg, world, set_id, tmp_path / "new")
    old = _old_result(pg, world, set_id, tmp_path / "old")
    replaced = eval_artifact_key(old.id, "gt_LK.tsv")
    world.store.put(replaced, b"T9\tGO:0000009\n")
    copies = {
        eval_artifact_key(old.id, name): (tmp_path / "old" / name).stat().st_size
        for name in (
            "gt_NK.tsv",
            "gt_PK.tsv",
            "pk_known_terms.tsv",
            "terms_of_interest.txt",
            "known_terms.tsv",
            PREDICTION_FILE,
        )
    }

    found = list(script.verdicts(pg, world.store, delete=False, evaluation_sets=[world.window.id]))

    by_key = {v.key: v for v in found}
    assert {k for k, v in by_key.items() if v.decision == script.DELETE} == set(copies)
    assert {k: by_key[k].bytes for k in copies} == copies
    assert by_key[replaced].decision == script.KEEP
    assert "not to the recorded sha256" in by_key[replaced].reason
    # The files only the run produces are not inputs and are never looked at.
    assert eval_artifact_key(old.id, "PK/evaluation_all.tsv") not in by_key
    # The window's inputs another result stored once prove themselves by their key;
    # the two nobody stores, by their writers.
    assert "eval_inputs/" in by_key[eval_artifact_key(old.id, "gt_PK.tsv")].reason
    assert by_key[eval_artifact_key(old.id, "known_terms.tsv")].reason == (
        "its writer rebuilds the same bytes"
    )
    assert by_key[eval_artifact_key(old.id, PREDICTION_FILE)].reason == (
        "its writer rebuilds the same bytes"
    )
    summary = script.summarise(found, deleting=False)
    assert summary["bytes_it_would_free"] == sum(copies.values())
    assert all(world.store.exists(key) for key in copies)

    deleted = list(script.verdicts(pg, world.store, delete=True, evaluation_sets=[world.window.id]))

    assert {v.key for v in deleted if v.decision == script.DELETED} == set(copies)
    assert not any(world.store.exists(key) for key in copies)
    assert world.store.exists(replaced)
    # Its bytes back, so the old result's zip can be read whole: a replaced file is
    # refused by the zip too, for the same reason it was kept.
    world.store.put(replaced, (tmp_path / "old" / "gt_LK.tsv").read_bytes())
    pg.expire_all()
    archive = _zip(pg, pg.get(EvaluationResult, old.id), tmp_path / "zip")
    for name in ("gt_NK.tsv", "known_terms.tsv", PREDICTION_FILE, "terms_of_interest.txt"):
        assert archive[name] == (tmp_path / "old" / name).read_bytes(), name


@pytest.mark.integration
def test_a_copy_of_a_result_older_than_the_digests_is_kept(
    pg: Session,  # noqa: F811
    world: World,
    tmp_path: Path,
) -> None:
    set_id = _scored_set(pg, world)
    old = _old_result(pg, world, set_id, tmp_path / "old")
    record = dict(old.results)
    record["artifacts"] = {"keys": old.results["artifacts"]["keys"]}
    record.pop("terms_of_interest")
    pg.execute(
        update(EvaluationResult.__table__)
        .where(EvaluationResult.__table__.c.id == old.id)
        .values(results=record)
    )
    pg.commit()

    found = list(script.verdicts(pg, world.store, delete=True, evaluation_sets=[world.window.id]))

    assert found and all(v.decision == script.KEEP for v in found)
    assert all("recorded no sha256" in v.reason for v in found)
    assert all(world.store.exists(v.key) for v in found)
